"""Guard against a broken checker being mistaken for a successful proof."""
import unittest

from check import classify_output, state_counts


class ResultClassification(unittest.TestCase):
    def test_count_the_final_summary_even_if_tlc_prints_progress(self):
        progress = ("Progress(9) at 17:34:26: 85,464 states generated (85,464 s/min), "
                    "14,586 distinct states found (14,586 ds/min), 6,167 states left on queue.\n")
        done = "Model checking completed. No error has been found.\n"
        summary = "696236 states generated, 87312 distinct states found, 0 states left on queue.\n"
        self.assertEqual(state_counts(progress + done + summary), (696236, 87312, 0))
        self.assertTrue(classify_output(progress + done + summary, 0, "pass"))
        self.assertFalse(classify_output(progress.replace("6,167", "0") + done, 0, "pass"))
        self.assertFalse(classify_output(done + summary + summary, 0, "pass"))

    def test_positive_requires_exhaustion_and_clean_exit(self):
        success = "Model checking completed. No error has been found.\n42 states generated, 20 distinct states found, 0 states left on queue."
        self.assertTrue(classify_output(success, 0, "pass"))
        self.assertFalse(classify_output(success, -9, "pass"))
        self.assertFalse(classify_output(success.replace("0 states left", "1 states left"), 0, "pass"))
        self.assertFalse(classify_output(success + "\nError: invariant broken", 0, "pass"))

    def test_negative_requires_named_counterexample(self):
        trace = "Error: Invariant Fence is violated.\nError: The behavior up to this point is:\nState 1:"
        self.assertTrue(classify_output(trace, 12, "invariant:Fence"))
        self.assertFalse(classify_output(trace, 12, "invariant:Other"))
        self.assertFalse(classify_output(trace, 1, "invariant:Fence"))
        self.assertFalse(classify_output("Parse error", 12, "invariant:Fence"))
        self.assertFalse(classify_output("Error: Invariant Fence is violated.", 12, "invariant:Fence"))

    def test_liveness_requires_temporal_counterexample(self):
        prefix = ("Error: Temporal properties were violated.\n"
                  "Error: The following behavior constitutes a counter-example:\n"
                  "State 1: <Initial predicate>\nState 2: <Submit>\n")
        summary = "8 states generated, 3 distinct states found, 0 states left on queue.\n"
        for loop in ("State 3: Stuttering\n", "Back to state 1: <Restart>\n"):
            trace = prefix + loop
            with self.subTest(loop=loop):
                self.assertTrue(classify_output(trace + summary, 13, "liveness"))
                self.assertFalse(classify_output(trace + summary, 12, "liveness"))
                self.assertFalse(classify_output(trace, 13, "liveness"))
                self.assertFalse(classify_output(trace + summary.replace("0 states left", "1 states left"),
                                                 13, "liveness"))
        self.assertFalse(classify_output(prefix + summary, 13, "liveness"))
        self.assertFalse(classify_output("Out of memory", 13, "liveness"))


if __name__ == "__main__":
    unittest.main()
