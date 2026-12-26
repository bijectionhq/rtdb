"""Bindings between observation ports and their decisions."""

from shell_tests.base import ShellCase


class ObservationShellTests(ShellCase):
    def test_span_recording_installs_nonzero_ids_and_drains_only_admitted_spans(self):
        for law, original, mutant in (
            ("only the installed sequence value is returned and contention retries from the observed value",
             "compare_exchange_weak(previous, next,", "compare_exchange_weak(previous, previous.wrapping_add(1),"),
            ("only the installed sequence value is returned and contention retries from the observed value",
             "Err(current) => previous = current,", "Err(current) => return current,"),
            ("the recorder starts from zero and refuses zero capacity",
             "trace_capacity_valid(capacity)", "trace_capacity_valid(1)"),
            ("children inherit the trace and every span takes its own identifier",
             "Some(parent) => parent.trace_id,", "Some(_) => [0; 16],"),
            ("completion checks closure and capacity under the queue lock before pushing and waking",
             "span_queue_accepts(queue.closed, queue.spans.len(), self.shared.capacity)",
             "span_queue_accepts(false, queue.spans.len(), self.shared.capacity)"),
            ("the receiver drains FIFO before observing closure or registering its waker",
             "queue.spans.pop_front()", "queue.spans.pop_back()"),
        ):
            self.check_rejected_replacements("span-recording", law, original, (mutant,))
