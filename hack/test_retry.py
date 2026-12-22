import os
import subprocess
import tempfile
import unittest

RETRY = os.path.join(os.path.dirname(os.path.abspath(__file__)), "retry.sh")


def retry(fail_times, status=3):
    """Runs retry.sh on a command that fails fail_times times, then succeeds."""
    with tempfile.TemporaryDirectory() as dir:
        count = os.path.join(dir, "count")
        command = f'n=$(cat {count} 2>/dev/null || echo 0); echo $((n + 1)) > {count}; [ "$n" -ge {fail_times} ] || exit {status}'
        result = subprocess.run([RETRY, "bash", "-c", command], env={**os.environ, "RETRY_DELAY": "0"},
                                capture_output=True, text=True)
        with open(count) as f:
            return result.returncode, int(f.read())


class RetryTest(unittest.TestCase):
    def test_stops_at_the_first_success(self):
        self.assertEqual(retry(0), (0, 1))
        self.assertEqual(retry(2), (0, 3))

    def test_fails_with_the_last_status_after_three_tries(self):
        self.assertEqual(retry(3, status=7), (7, 3))


if __name__ == "__main__":
    unittest.main()
