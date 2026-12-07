import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from market import trades_pb2
from solana import dex_block_message_pb2

import fields
import rows


def trade(message, network, hash_, side, pool="pool"):
    t = message.Trades.add()
    t.Transaction.Chain.Id = network
    t.Transaction.Block.Timestamp = 1796554612
    h = t.Transaction.TransactionHeader
    h.Hash, h.Index, h.FeePayer, h.Fee = hash_, 256, "payer", 1.5e-05
    t.Side = side
    t.Amounts.Base, t.Amounts.Quote = 137.5, 0.25
    t.AmountsInUsd.Base, t.AmountsInUsd.Quote = 9.5, 9.25
    t.Price, t.PriceInUsd = 0.5, 0.125
    t.Trader.Address = "trader"
    t.Pair.Token.Address, t.Pair.Token.Symbol = "mint", "TKN"
    t.Pair.QuoteToken.Address, t.Pair.QuoteToken.Symbol = "So11111111111111111111111111111111111111112", "WSOL"
    m = t.Pair.Market
    m.Protocol, m.ProtocolFamily, m.Program = "pump_amm", "Pumpswap", "pAMM"
    t.Pair.Pool.Address = pool


class TradingRowsTest(unittest.TestCase):
    def setUp(self):
        message = trades_pb2.TradesMessage()
        trade(message, "bid:solana", "h1", 1)
        trade(message, "bid:base", "0xabc", 0)
        trade(message, "bid:solana", "h2", 0)
        self.value = message.SerializeToString()

    def test_keeps_one_network_and_the_position_in_the_message(self):
        got = rows.trading_rows(self.value, partition=3, offset=77, kafka_ms=1796554612400)
        self.assertEqual([r["TransactionHeader_Hash"] for r in got], ["h1", "h2"])
        self.assertEqual([(r["kafka_partition"], r["kafka_offset"], r["kafka_pos"]) for r in got], [(3, 77, 0), (3, 77, 2)])

    def test_row_has_every_table_column_with_the_api_spelling(self):
        row = rows.trading_rows(self.value, 3, 77, 1796554612400)[0]
        for column, _, _ in fields.CORE:
            self.assertIn(column, row)
        self.assertEqual(row["Side"], "Sell")                    # the topic sends a number, the API a word
        self.assertEqual(row["Block_Time"], "2026-12-06 10:56:52")
        self.assertEqual(row["kafka_time"], "2026-12-06 10:56:52.400")
        self.assertEqual(row["TradeIndex"], 0)                   # the message has no trade index
        self.assertEqual((row["Amounts_Base"], row["Pair_Pool_Address"], row["TransactionHeader_Index"]), (137.5, "pool", 256))
        self.assertEqual(row["Pair_Market_ProtocolFamily"], "Pumpswap")

    def test_no_network_filter_keeps_every_trade(self):
        self.assertEqual(len(rows.trading_rows(self.value, 0, 1, 0, network=None)), 3)


class SolanaRowsTest(unittest.TestCase):
    def test_one_row_per_trade_with_addresses_as_text(self):
        block = dex_block_message_pb2.DexParsedBlockMessage()
        block.Header.Slot, block.Header.Timestamp = 478156089, 1796554623
        tx = block.Transactions.add()
        tx.Index, tx.Signature, tx.Status.Success = 65, b"\x01" * 64, True
        tx.Header.Fee, tx.Header.FeePayer = 10050, b"\x02" * 32
        for amount in (5, 7):
            t = tx.Trades.add()
            t.InstructionIndex = 10
            t.Dex.ProtocolName, t.Dex.ProtocolFamily, t.Dex.ProgramAddress = "pump_amm", "Pumpswap", b"\x03" * 32
            t.Market.MarketAddress = b"\x04" * 32
            t.Buy.Amount, t.Buy.Currency.Symbol, t.Buy.Currency.Decimals, t.Buy.Currency.MintAddress = amount, "TKN", 6, b"\x05" * 32
            t.Sell.Amount, t.Sell.Currency.Symbol, t.Sell.Currency.Decimals = 9, "WSOL", 9
            t.Buy.AmountInUSD = 1.5
        got = rows.solana_rows(block.SerializeToString(), partition=1, offset=9, kafka_ms=1796554623900)
        self.assertEqual([(r["Buy_Amount"], r["kafka_pos"]) for r in got], [(5, 0), (7, 1)])
        row = got[0]
        self.assertEqual(row["Signature"], rows.b58(b"\x01" * 64))
        self.assertEqual((row["Block_Slot"], row["Tx_Index"], row["Tx_Success"], row["Tx_Fee"]), (478156089, 65, 1, 10050))
        self.assertEqual((row["Protocol_Family"], row["Buy_Decimals"], row["Sell_Symbol"], row["Sell_Mint"]), ("Pumpswap", 6, "WSOL", ""))
        for column, _ in rows.SOLANA_COLUMNS:
            self.assertIn(column, row)

    def test_base58(self):
        self.assertEqual(rows.b58(b"hello world"), "StV1DL6CwTryKyV")
        self.assertEqual(rows.b58(b"\x00" * 32), "1" * 32)
        self.assertEqual(rows.b58(b""), "")


if __name__ == "__main__":
    unittest.main()
