//! Reusable slot-based buffer arena for simulated UDP datagrams.
//!
//! Avoids per-packet heap allocations across multi-hour runs while preventing
//! use-after-free bugs via generational [`PacketId`] handles and tracking live
//! packet count for conservation invariants.

/// Generational handle to a datagram stored inside a [`PacketPool`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PacketId {
    slot: u32,
    generation: u32,
}

/// Arena of reusable packet byte buffers keyed by [`PacketId`].
#[derive(Debug, Default)]
pub struct PacketPool {
    slots: Vec<PacketSlot>,
    free_slots: Vec<u32>,
    live: usize,
}

impl PacketPool {
    /// Creates an empty packet pool with no pre-allocated slots.
    #[cfg(test)]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a packet pool pre-sized for `capacity` concurrent in-flight packets.
    pub fn with_capacity(capacity: usize) -> Self {
        let mut slots = Vec::with_capacity(capacity);
        let mut free_slots = Vec::with_capacity(capacity);
        for idx in (0..capacity).rev() {
            slots.push(PacketSlot {
                data: Vec::with_capacity(DEFAULT_SLOT_CAPACITY),
                generation: 0,
                live: false,
            });
            free_slots.push(idx as u32);
        }
        Self {
            slots,
            free_slots,
            live: 0,
        }
    }

    /// Stores `bytes` in a free or newly grown slot and returns its generationerational handle.
    ///
    /// # Panics
    ///
    /// Panics if more than `u32::MAX` distinct concurrent packet slots are required.
    pub fn alloc(&mut self, bytes: &[u8]) -> PacketId {
        self.live += 1;
        if let Some(slot) = self.free_slots.pop() {
            let entry = &mut self.slots[slot as usize];
            entry.data.clear();
            entry.data.extend_from_slice(bytes);
            entry.live = true;
            return PacketId {
                slot,
                generation: entry.generation,
            };
        }

        let slot = u32::try_from(self.slots.len()).expect("packet pool slot index overflow");
        let mut data = Vec::with_capacity(bytes.len().max(DEFAULT_SLOT_CAPACITY));
        data.extend_from_slice(bytes);
        self.slots.push(PacketSlot {
            data,
            generation: 0,
            live: true,
        });
        PacketId {
            slot,
            generation: 0,
        }
    }

    /// Returns the payload slice for a live `id`, or `None` if stale or already freed.
    pub fn get(&self, id: PacketId) -> Option<&[u8]> {
        let entry = self.slots.get(id.slot as usize)?;
        (entry.live && entry.generation == id.generation).then_some(entry.data.as_slice())
    }

    /// Releases `id` back to the free list while keeping its buffer allocation for reuse.
    ///
    /// Returns `true` if `id` was live, or `false` if already freed or stale.
    pub fn free(&mut self, id: PacketId) -> bool {
        let Some(entry) = self.slots.get_mut(id.slot as usize) else {
            return false;
        };
        if !entry.live || entry.generation != id.generation {
            return false;
        }
        entry.live = false;
        entry.generation = entry.generation.wrapping_add(1);
        entry.data.clear();
        self.free_slots.push(id.slot);
        self.live -= 1;
        true
    }

    /// Returns the number of currently live in-flight packets in the pool.
    pub fn live_count(&self) -> usize {
        self.live
    }

    /// Returns the total number of buffer slots currently backed by memory.
    #[cfg(test)]
    pub fn slot_capacity(&self) -> usize {
        self.slots.len()
    }
}

#[derive(Debug)]
struct PacketSlot {
    data: Vec<u8>,
    generation: u32,
    live: bool,
}

const DEFAULT_SLOT_CAPACITY: usize = 1500;

#[cfg(test)]
mod tests {
    use super::PacketPool;

    #[test]
    fn alloc_get_free_and_generation_guard() {
        let mut pool = PacketPool::new();
        let a = pool.alloc(b"rtp-packet-1");
        let b = pool.alloc(b"rtp-packet-2");
        assert_eq!(pool.live_count(), 2);
        assert_eq!(pool.get(a), Some(b"rtp-packet-1".as_slice()));
        assert_eq!(pool.get(b), Some(b"rtp-packet-2".as_slice()));

        assert!(pool.free(a));
        assert!(!pool.free(a));
        assert_eq!(pool.get(a), None);
        assert_eq!(pool.live_count(), 1);

        let c = pool.alloc(b"reused-slot");
        assert_eq!(pool.slot_capacity(), 2);
        assert_eq!(pool.get(a), None);
        assert_eq!(pool.get(c), Some(b"reused-slot".as_slice()));
        assert_eq!(pool.live_count(), 2);

        assert!(pool.free(b));
        assert!(pool.free(c));
        assert_eq!(pool.live_count(), 0);
    }

    #[test]
    fn with_capacity_reuses_preallocated_slots_in_order() {
        let mut pool = PacketPool::with_capacity(4);
        assert_eq!(pool.slot_capacity(), 4);
        assert_eq!(pool.live_count(), 0);

        let ids: Vec<_> = (0..4).map(|i| pool.alloc(&[i as u8; 16])).collect();
        assert_eq!(pool.slot_capacity(), 4);
        assert_eq!(pool.live_count(), 4);
        for (i, id) in ids.iter().enumerate() {
            assert_eq!(pool.get(*id), Some([i as u8; 16].as_slice()));
        }
    }
}
