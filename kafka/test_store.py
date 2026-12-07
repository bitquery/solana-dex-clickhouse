import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import store


class StartOffsetsTest(unittest.TestCase):
    def test_a_stored_partition_resumes_one_after_its_last_offset(self):
        self.assertEqual(store.start_offsets([0, 1, 2], {0: 41, 2: 7}, default="latest"), {0: 42, 1: "latest", 2: 8})

    def test_an_empty_table_uses_the_default_everywhere(self):
        self.assertEqual(store.start_offsets([0, 1], {}, default="earliest"), {0: "earliest", 1: "earliest"})


class TablesTest(unittest.TestCase):
    def test_trades_table_has_the_guide_columns_and_the_kafka_position(self):
        sql = store.create_statements("trading.trades", "dex.trades_kafka")[-1]
        for name in ("Block_Time DateTime('UTC')", "Pair_Pool_Address String", "kafka_partition UInt16", "kafka_offset UInt64", "kafka_pos UInt32"):
            self.assertIn(name, sql)
        self.assertIn("ORDER BY (Block_Time, TransactionHeader_Hash, kafka_partition, kafka_offset, kafka_pos)", sql)

    def test_solana_table(self):
        sql = store.create_statements("solana.dextrades.proto", "dex.solana_dextrades_kafka")[-1]
        self.assertIn("Signature String", sql)
        self.assertIn("ORDER BY (Block_Time, Signature, kafka_partition, kafka_offset, kafka_pos)", sql)

    def test_table_name_is_checked(self):
        with self.assertRaises(SystemExit):
            store.create_statements("trading.trades", "dex.trades; DROP TABLE x")


if __name__ == "__main__":
    unittest.main()
