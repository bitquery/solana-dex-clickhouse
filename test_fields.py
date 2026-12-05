import unittest
from datetime import datetime, timezone

import fields

QUERY_ROW = {   # shape of a row from a query
    "Block": {"Time": "2026-12-04T08:00:00Z"}, "TradeIndex": 3, "Side": "buy", "Price": 67.5, "PriceInUsd": 7.107567e-07,
    "Amounts": {"Base": 16.25, "Quote": 1108.5}, "AmountsInUsd": {"Base": 1108.1, "Quote": 1108.1},
    "TransactionHeader": {"Hash": "h" * 88, "Index": 349, "FeePayer": "payer", "Fee": 0.000005},
    "Trader": {"Address": "trader"},
    "Pair": {"Token": {"Address": "So11111111111111111111111111111111111111112", "Symbol": "SOL"},
             "QuoteToken": {"Address": "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v", "Symbol": "USDC"},
             "Market": {"Protocol": "orca_whirlpool", "ProtocolFamily": "OrcaWhirpool", "Program": "whirL"},
             "Pool": {"Address": "pool"}}}


class SelectionTest(unittest.TestCase):
    def test_selection_groups_nested_fields(self):
        text = fields.selection()
        self.assertIn("Block{Time}", text)
        self.assertIn("TransactionHeader{Hash Index FeePayer Fee}", text)
        self.assertIn("Pool{Address}", text)        # Pool.Id is empty on every row; the address is the field to use
        self.assertNotIn("Id", text)

    def test_every_column_is_named_once(self):
        names = [column for column, _, _ in fields.CORE]
        self.assertEqual(len(names), len(set(names)))
        for name in fields.KEY:
            self.assertIn(name, names)


class SchemaFileTest(unittest.TestCase):
    def test_schema_sql_is_what_the_code_creates(self):
        import os
        import ch
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "schema.sql")) as f:
            text = f.read()
        statements = "\n".join(line for line in text.split("\n") if not line.startswith("--")).strip()
        self.addCleanup(setattr, ch, "TABLE", ch.TABLE)
        ch.TABLE = "dex.trades"                 # schema.sql is written for the default table name
        self.assertEqual(statements, ";\n\n".join(ch.create_statements()) + ";")


class BlockTimeTest(unittest.TestCase):
    WANT = datetime(2026, 12, 4, 10, 34, 3, tzinfo=timezone.utc)

    def test_query_and_stream_times_map_to_the_same_second(self):
        for text in ("2026-12-04T10:34:03Z", "2026-12-04T10:34:03.4Z", "2026-12-04T10:34:03.25Z", "2026-12-04T10:34:03.999999999Z",
                     "2026-12-04T10:34:03+00:00", "2026-12-04T16:04:03+05:30", "2026-12-04 10:34:03.4 +0000"):
            self.assertEqual(fields.block_second(text), self.WANT, text)      # the fraction is cut, not rounded

    def test_a_time_with_no_zone_or_no_time_is_refused(self):
        for text in ("2026-12-04T10:34:03", "2026-12-04", "", "yesterday"):
            with self.assertRaises(ValueError, msg=text):
                fields.block_second(text)


class SliceTest(unittest.TestCase):
    JUP = "JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN"

    def test_no_option_is_the_whole_market(self):
        self.assertEqual(fields.parse_slice(), {"family": None, "tokens": None})
        self.assertEqual(fields.slice_name(fields.parse_slice()), "all")

    def test_tokens_are_stripped_sorted_and_named(self):
        got = fields.parse_slice(tokens=" %s , So11111111111111111111111111111111111111112" % self.JUP)
        self.assertEqual(got["tokens"], sorted([self.JUP, "So11111111111111111111111111111111111111112"]))
        self.assertTrue(fields.slice_name(got).startswith("slice-"))
        self.assertNotEqual(fields.slice_name(got), fields.slice_name(fields.parse_slice(tokens=self.JUP)))

    def test_an_empty_option_is_refused_because_it_would_mean_the_whole_market(self):
        for bad in ("", " ", ",", self.JUP + ",", "not an address"):
            with self.assertRaises(ValueError, msg=repr(bad)):
                fields.parse_slice(tokens=bad)
        for bad in ("", " ", 'Pump"swap'):
            with self.assertRaises(ValueError, msg=repr(bad)):
                fields.parse_slice(family=bad)


class MapRowTest(unittest.TestCase):
    def test_a_query_row(self):
        row = fields.map_row(QUERY_ROW)
        self.assertEqual(fields.key_of(row), ("h" * 88, 3))
        self.assertEqual(row["Block_Time"], datetime(2026, 12, 4, 8, 0, tzinfo=timezone.utc))
        self.assertEqual(row["Pair_Pool_Address"], "pool")
        self.assertEqual(set(row), {column for column, _, _ in fields.CORE})

    def test_whole_number_floats_arrive_as_integers_on_the_stream(self):
        row = fields.map_row(dict(QUERY_ROW, Amounts={"Base": 20, "Quote": 3}))
        self.assertIsInstance(row["Amounts_Base"], float)
        self.assertEqual(row["Amounts_Base"], 20.0)

    def test_the_stream_sends_null_for_some_groups(self):
        row = fields.map_row(dict(QUERY_ROW, Trader=None, AmountsInUsd=None, Price=None))
        self.assertEqual((row["Trader_Address"], row["AmountsInUsd_Base"], row["Price"]), ("", 0.0, 0.0))

    def test_a_row_with_no_hash_or_no_time_is_refused(self):
        with self.assertRaises(ValueError):
            fields.map_row(dict(QUERY_ROW, TransactionHeader={"Hash": "", "Index": 1}))
        with self.assertRaises(ValueError):
            fields.map_row(dict(QUERY_ROW, Block={}))


if __name__ == "__main__":
    unittest.main()
