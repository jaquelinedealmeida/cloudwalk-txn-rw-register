import json
import subprocess
import sys
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]


class SingleNodeProtocolTests(unittest.TestCase):
    def test_init_and_ordered_transaction(self):
        messages = [
            {
                "src": "c1",
                "dest": "n1",
                "body": {
                    "type": "init",
                    "node_id": "n1",
                    "node_ids": ["n1"],
                    "msg_id": 1,
                },
            },
            {
                "src": "c1",
                "dest": "n1",
                "body": {
                    "type": "txn",
                    "msg_id": 2,
                    "txn": [["r", 1, None], ["w", 1, 42], ["r", 1, None]],
                },
            },
            {
                "src": "c1",
                "dest": "n1",
                "body": {
                    "type": "txn",
                    "msg_id": 3,
                    "txn": [["r", 1, None]],
                },
            },
        ]
        payload = "".join(json.dumps(item) + "\n" for item in messages)
        process = subprocess.run(
            [sys.executable, str(PROJECT_ROOT / "main.py")],
            input=payload,
            text=True,
            capture_output=True,
            cwd=PROJECT_ROOT,
            timeout=5,
        )
        self.assertEqual(process.returncode, 0, process.stderr)

        replies = [json.loads(line) for line in process.stdout.splitlines()]
        self.assertEqual(len(replies), 3)
        self.assertEqual(replies[0]["body"]["type"], "init_ok")
        self.assertEqual(replies[0]["body"]["in_reply_to"], 1)
        self.assertEqual(
            replies[1]["body"]["txn"],
            [["r", 1, None], ["w", 1, 42], ["r", 1, 42]],
        )
        self.assertEqual(replies[2]["body"]["txn"], [["r", 1, 42]])
        self.assertEqual(replies[1]["body"]["in_reply_to"], 2)
        self.assertEqual(replies[2]["body"]["in_reply_to"], 3)


if __name__ == "__main__":
    unittest.main()
