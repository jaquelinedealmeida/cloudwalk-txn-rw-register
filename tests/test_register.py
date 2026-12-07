import unittest

from main import Register


class RegisterTests(unittest.TestCase):
    def test_missing_key_returns_none(self):
        register = Register()
        self.assertIsNone(register.read(10))

    def test_local_write_can_be_read(self):
        register = Register()
        register.write_local(1, 42, "n1")
        self.assertEqual(register.read(1), 42)

    def test_higher_version_wins(self):
        register = Register()
        register.merge(1, 10, [1, "n1"])
        register.merge(1, 20, [2, "n2"])
        self.assertEqual(register.read(1), 20)

    def test_duplicate_replication_is_idempotent(self):
        register = Register()
        register.merge(1, 42, [3, "n1"])
        register.merge(1, 42, [3, "n1"])
        self.assertEqual(register.read(1), 42)

    def test_reordered_replication_does_not_overwrite_newer_value(self):
        register = Register()
        register.merge(1, 99, [8, "n2"])
        register.merge(1, 11, [4, "n1"])
        self.assertEqual(register.read(1), 99)

    def test_equal_counter_uses_node_id_tie_break(self):
        register = Register()
        register.merge(1, 10, [5, "n1"])
        register.merge(1, 20, [5, "n2"])
        self.assertEqual(register.read(1), 20)

    def test_merge_advances_lamport_clock(self):
        register = Register()
        register.merge(1, 7, [12, "n2"])
        version = register.write_local(2, 8, "n1")
        self.assertEqual(version, (13, "n1"))

    def test_invalid_version_rejected(self):
        register = Register()
        with self.assertRaises(ValueError):
            register.merge(1, 2, [1])


if __name__ == "__main__":
    unittest.main()
