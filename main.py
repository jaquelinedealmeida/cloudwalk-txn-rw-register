#!/usr/bin/env python3
"""Maelstrom txn-rw-register node (Levels 1 and 2)."""

from __future__ import annotations

import json
import sys
from collections import deque
from dataclasses import dataclass, field
from typing import Any


@dataclass
class Register:
    """In-memory LWW register. Version ordering is (Lamport counter, node id)."""

    values: dict[int, tuple[tuple[int, str], int]] = field(default_factory=dict)
    clock: int = 0

    def read(self, key: int) -> int | None:
        entry = self.values.get(key)
        return None if entry is None else entry[1]

    def write_local(self, key: int, value: int, node_id: str) -> tuple[int, str]:
        self.clock += 1
        version = (self.clock, node_id)
        self._merge(key, value, version)
        return version

    def merge(self, key: int, value: int, version: list[Any] | tuple[Any, ...]) -> None:
        if not isinstance(version, (list, tuple)) or len(version) != 2:
            raise ValueError("version must be [lamport_counter, node_id]")
        counter, writer = version
        if type(counter) is not int or not isinstance(writer, str):
            raise ValueError("invalid version fields")
        self.clock = max(self.clock, counter)
        self._merge(key, value, (counter, writer))

    def _merge(self, key: int, value: int, version: tuple[int, str]) -> None:
        current = self.values.get(key)
        if current is None or version > current[0]:
            self.values[key] = (version, value)


@dataclass
class ActiveTransaction:
    request_src: str
    request_msg_id: int | None
    operations: list[list[Any]]
    index: int = 0
    result: list[list[Any]] = field(default_factory=list)
    pending_msg_id: int | None = None
    awaiting: set[str] = field(default_factory=set)


class MaelstromNode:
    def __init__(self) -> None:
        self.node_id: str | None = None
        self.node_ids: list[str] = []
        self.register = Register()
        self.next_msg_id = 1
        self.pending_replications: dict[int, tuple[ActiveTransaction, set[str]]] = {}
        self.txn_queue: deque[ActiveTransaction] = deque()
        self.active_txn: ActiveTransaction | None = None

    def _send(self, destination: str, body: dict[str, Any]) -> None:
        if self.node_id is None:
            raise RuntimeError("node has not been initialized")
        message = {"src": self.node_id, "dest": destination, "body": body}
        sys.stdout.write(json.dumps(message, separators=(",", ":")) + "\n")
        sys.stdout.flush()

    def _next_id(self) -> int:
        value = self.next_msg_id
        self.next_msg_id += 1
        return value

    def handle_message(self, message: dict[str, Any]) -> None:
        body = message.get("body")
        if not isinstance(body, dict):
            self._log("ignoring message with invalid body")
            return

        message_type = body.get("type")
        if message_type == "init":
            self._handle_init(message, body)
        elif message_type == "txn":
            self._handle_txn(message, body)
        elif message_type == "replicate":
            self._handle_replicate(message, body)
        elif message_type == "replicate_ok":
            self._handle_replicate_ok(message, body)
        else:
            self._log(f"ignoring unsupported message type: {message_type!r}")

    def _handle_init(self, message: dict[str, Any], body: dict[str, Any]) -> None:
        node_id = body.get("node_id")
        node_ids = body.get("node_ids")
        if not isinstance(node_id, str) or not isinstance(node_ids, list):
            self._log("invalid init message")
            return
        if not all(isinstance(item, str) for item in node_ids):
            self._log("invalid node_ids in init")
            return

        self.node_id = node_id
        self.node_ids = list(node_ids)
        reply = {"type": "init_ok"}
        if "msg_id" in body:
            reply["in_reply_to"] = body["msg_id"]
        self._send(message["src"], reply)

    def _handle_txn(self, message: dict[str, Any], body: dict[str, Any]) -> None:
        operations = body.get("txn")
        if not isinstance(operations, list):
            self._log("ignoring txn with invalid txn field")
            return

        copied: list[list[Any]] = []
        for operation in operations:
            if not isinstance(operation, list) or len(operation) != 3:
                self._log("ignoring txn with malformed operation")
                return
            op, key, value = operation
            if op not in ("r", "w") or type(key) is not int:
                self._log("ignoring txn with invalid operation or key")
                return
            if op == "r" and value is not None:
                self._log("read operation must have null as its value")
                return
            if op == "w" and type(value) is not int:
                self._log("write value must be an integer")
                return
            copied.append([op, key, value])

        transaction = ActiveTransaction(
            request_src=message["src"],
            request_msg_id=body.get("msg_id"),
            operations=copied,
        )
        self.txn_queue.append(transaction)
        self._start_next_transaction()

    def _start_next_transaction(self) -> None:
        if self.active_txn is not None or not self.txn_queue:
            return
        self.active_txn = self.txn_queue.popleft()
        self._advance_transaction()

    def _advance_transaction(self) -> None:
        transaction = self.active_txn
        if transaction is None:
            return

        while transaction.index < len(transaction.operations):
            operation = transaction.operations[transaction.index]
            op, key, value = operation

            if op == "r":
                transaction.result.append(["r", key, self.register.read(key)])
                transaction.index += 1
                continue

            # Apply locally first. The operation is then replicated to every peer.
            version = self.register.write_local(key, value, self.node_id or "")
            peers = [peer for peer in self.node_ids if peer != self.node_id]
            if not peers:
                transaction.result.append(["w", key, value])
                transaction.index += 1
                continue

            internal_msg_id = self._next_id()
            transaction.pending_msg_id = internal_msg_id
            transaction.awaiting = set(peers)
            self.pending_replications[internal_msg_id] = (transaction, set(peers))

            for peer in peers:
                self._send(
                    peer,
                    {
                        "type": "replicate",
                        "msg_id": internal_msg_id,
                        "key": key,
                        "value": value,
                        "version": [version[0], version[1]],
                    },
                )
            return  # Resume this transaction after acknowledgements arrive.

        self._finish_transaction(transaction)

    def _handle_replicate(self, message: dict[str, Any], body: dict[str, Any]) -> None:
        key = body.get("key")
        value = body.get("value")
        version = body.get("version")
        if type(key) is not int or type(value) is not int:
            self._log("invalid replicate payload")
            return
        try:
            self.register.merge(key, value, version)
        except ValueError as exc:
            self._log(f"invalid replicate version: {exc}")
            return

        reply = {"type": "replicate_ok"}
        if "msg_id" in body:
            reply["in_reply_to"] = body["msg_id"]
        self._send(message["src"], reply)

    def _handle_replicate_ok(self, message: dict[str, Any], body: dict[str, Any]) -> None:
        in_reply_to = body.get("in_reply_to")
        source = message.get("src")
        if type(in_reply_to) is not int or not isinstance(source, str):
            return
        pending = self.pending_replications.get(in_reply_to)
        if pending is None:
            return

        transaction, awaiting = pending
        awaiting.discard(source)
        transaction.awaiting.discard(source)
        if awaiting:
            return

        self.pending_replications.pop(in_reply_to, None)
        transaction.pending_msg_id = None
        operation = transaction.operations[transaction.index]
        transaction.result.append(["w", operation[1], operation[2]])
        transaction.index += 1
        self._advance_transaction()

    def _finish_transaction(self, transaction: ActiveTransaction) -> None:
        response: dict[str, Any] = {"type": "txn_ok", "txn": transaction.result}
        if transaction.request_msg_id is not None:
            response["in_reply_to"] = transaction.request_msg_id
        self._send(transaction.request_src, response)
        self.active_txn = None
        self._start_next_transaction()

    @staticmethod
    def _log(message: str) -> None:
        print(f"[node] {message}", file=sys.stderr)

    def run(self) -> None:
        for line in sys.stdin:
            if not line.strip():
                continue
            try:
                message = json.loads(line)
                if not isinstance(message, dict):
                    raise ValueError("top-level JSON value must be an object")
                self.handle_message(message)
            except (json.JSONDecodeError, ValueError, KeyError, TypeError) as exc:
                self._log(f"invalid input line: {exc}")


def main() -> None:
    MaelstromNode().run()


if __name__ == "__main__":
    main()
