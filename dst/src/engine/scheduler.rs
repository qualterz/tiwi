//! `Next`-driven action priority scheduler.

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::ops::ControlFlow;

use super::time::SimTime;
use super::world::World;

const MIN_RESCHEDULE_US: u64 = 1;

/// Type-erased action callback receiving the mutable [`World`].
pub(crate) type ActionCallback = Box<dyn FnMut(&mut World) -> Next>;

/// Rescheduling directive returned by scheduled action callbacks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Next {
    /// Wake again at exact elapsed simulation timestamp `At(t)`.
    At(SimTime),
    /// Wake again on the very next DES step.
    EveryStep,
    /// Unregister this callback.
    Done,
    /// Stop the run immediately (`Engine::step` returns `false`).
    Stop,
}

/// Priority queue + `EveryStep` list driving scheduled callbacks of type `F`.
pub(crate) struct ScheduleQueue<F> {
    heap: BinaryHeap<ScheduleEntry>,
    every_step: Vec<usize>,
    slots: Vec<Option<F>>,
    next_seq: u64,
}

impl<F> Default for ScheduleQueue<F> {
    fn default() -> Self {
        Self::new()
    }
}

impl<F> ScheduleQueue<F> {
    pub(crate) fn new() -> Self {
        Self {
            heap: BinaryHeap::new(),
            every_step: Vec::new(),
            slots: Vec::new(),
            next_seq: 0,
        }
    }

    pub(crate) fn push(&mut self, at: SimTime, cb: F) {
        let slot = self.slots.len();
        self.slots.push(Some(cb));
        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1);
        self.heap.push(ScheduleEntry { at, seq, slot });
    }

    pub(crate) fn next_at(&self) -> Option<SimTime> {
        self.heap.peek().map(|e| e.at)
    }

    pub(crate) fn take_every_step(&mut self) -> Vec<usize> {
        std::mem::take(&mut self.every_step)
    }

    pub(crate) fn take_slot(&mut self, slot: usize) -> Option<F> {
        self.slots[slot].take()
    }

    pub(crate) fn pop_heap(&mut self, now: SimTime) -> Option<(usize, F)> {
        while let Some(&top) = self.heap.peek() {
            if top.at > now {
                return None;
            }
            self.heap.pop();
            if let Some(cb) = self.slots[top.slot].take() {
                return Some((top.slot, cb));
            }
        }
        None
    }

    pub(crate) fn finish_slot(
        &mut self,
        slot: usize,
        now: SimTime,
        next: Next,
        cb: F,
    ) -> ControlFlow<()> {
        match next {
            Next::At(at) => {
                let target = at.max(now.saturating_add_micros(MIN_RESCHEDULE_US));
                self.reschedule(slot, target, cb);
                ControlFlow::Continue(())
            }
            Next::EveryStep => {
                self.slots[slot] = Some(cb);
                self.every_step.push(slot);
                ControlFlow::Continue(())
            }
            Next::Done => ControlFlow::Continue(()),
            Next::Stop => ControlFlow::Break(()),
        }
    }

    fn reschedule(&mut self, slot: usize, at: SimTime, cb: F) {
        self.slots[slot] = Some(cb);
        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1);
        self.heap.push(ScheduleEntry { at, seq, slot });
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ScheduleEntry {
    at: SimTime,
    seq: u64,
    slot: usize,
}

impl Ord for ScheduleEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .at
            .cmp(&self.at)
            .then_with(|| other.seq.cmp(&self.seq))
    }
}

impl PartialOrd for ScheduleEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
