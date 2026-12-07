"""Turn one Kafka message into table rows. Pure functions: no network, no ClickHouse.

`trading.trades` carries `TradesMessage` (many trades of many networks per message).
`solana.dextrades.proto` carries `DexParsedBlockMessage` (part of one Solana block).
Every row keeps where it came from: partition, offset and position in the message."""
from datetime import datetime, timezone

from market import trades_pb2
from solana import dex_block_message_pb2

import fields

SIDE = {value.number: value.name for value in trades_pb2.Trade.DESCRIPTOR.fields_by_name["Side"].enum_type.values}
KAFKA_COLUMNS = [("kafka_partition", "UInt16"), ("kafka_offset", "UInt64"), ("kafka_pos", "UInt32"),
                 ("kafka_time", "DateTime64(3, 'UTC')")]
SOLANA_COLUMNS = [
    ("Block_Time", "DateTime('UTC')"), ("Block_Slot", "UInt64"), ("Signature", "String"), ("Tx_Index", "UInt32"),
    ("Tx_Success", "UInt8"), ("Tx_Fee", "UInt64"), ("Fee_Payer", "String"), ("Instruction_Index", "UInt32"),
    ("Protocol_Name", "LowCardinality(String)"), ("Protocol_Family", "LowCardinality(String)"),
    ("Program_Address", "LowCardinality(String)"), ("Market_Address", "String"),
    ("Buy_Mint", "String"), ("Buy_Symbol", "String"), ("Buy_Decimals", "UInt8"), ("Buy_Amount", "UInt64"),
    ("Buy_AmountInUSD", "Float64"), ("Buy_Account", "String"),
    ("Sell_Mint", "String"), ("Sell_Symbol", "String"), ("Sell_Decimals", "UInt8"), ("Sell_Amount", "UInt64"),
    ("Sell_AmountInUSD", "Float64"), ("Sell_Account", "String"),
]
_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def b58(data):
    """Base58, the text form of a Solana address or signature. The topic sends raw bytes."""
    number, text = int.from_bytes(data, "big"), ""
    while number:
        number, digit = divmod(number, 58)
        text = _ALPHABET[digit] + text
    return "1" * (len(data) - len(data.lstrip(b"\x00"))) + text


def _second(unix):
    return datetime.fromtimestamp(unix, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _where(partition, offset, pos, kafka_ms):
    return {"kafka_partition": partition, "kafka_offset": offset, "kafka_pos": pos,
            "kafka_time": "%s.%03d" % (_second(kafka_ms // 1000), kafka_ms % 1000)}


def trading_rows(value, partition, offset, kafka_ms, network="bid:solana"):
    """Rows for the `fields.CORE` columns from one `trading.trades` message. `network` keeps one
    chain (None keeps all). The message has no trade index, so TradeIndex is 0 on every row."""
    message = trades_pb2.TradesMessage()
    message.ParseFromString(value)
    out = []
    for pos, trade in enumerate(message.Trades):
        if network and trade.Transaction.Chain.Id != network:
            continue
        header, pair = trade.Transaction.TransactionHeader, trade.Pair
        row = {
            "Block_Time": _second(trade.Transaction.Block.Timestamp),
            "TransactionHeader_Hash": header.Hash, "TransactionHeader_Index": header.Index, "TradeIndex": 0,
            "Side": SIDE.get(trade.Side, str(trade.Side)),
            "Amounts_Base": trade.Amounts.Base, "Amounts_Quote": trade.Amounts.Quote,
            "Price": trade.Price, "PriceInUsd": trade.PriceInUsd,
            "AmountsInUsd_Base": trade.AmountsInUsd.Base, "AmountsInUsd_Quote": trade.AmountsInUsd.Quote,
            "Trader_Address": trade.Trader.Address,
            "TransactionHeader_FeePayer": header.FeePayer, "TransactionHeader_Fee": header.Fee,
            "Pair_Token_Address": pair.Token.Address, "Pair_Token_Symbol": pair.Token.Symbol,
            "Pair_QuoteToken_Address": pair.QuoteToken.Address, "Pair_QuoteToken_Symbol": pair.QuoteToken.Symbol,
            "Pair_Market_Protocol": pair.Market.Protocol, "Pair_Market_ProtocolFamily": pair.Market.ProtocolFamily,
            "Pair_Market_Program": pair.Market.Program, "Pair_Pool_Address": pair.Pool.Address,
        }
        row.update(_where(partition, offset, pos, kafka_ms))
        out.append(row)
    return out


def _side(prefix, side):
    return {prefix + "_Mint": b58(side.Currency.MintAddress), prefix + "_Symbol": side.Currency.Symbol,
            prefix + "_Decimals": side.Currency.Decimals, prefix + "_Amount": side.Amount,
            prefix + "_AmountInUSD": side.AmountInUSD, prefix + "_Account": b58(side.Account.Address)}


def solana_rows(value, partition, offset, kafka_ms):
    """One row per trade from one `solana.dextrades.proto` message. Amounts are raw integers:
    divide by 10^Decimals. Addresses and signatures arrive as bytes and are stored as base58 text."""
    block = dex_block_message_pb2.DexParsedBlockMessage()
    block.ParseFromString(value)
    out, pos, when = [], 0, _second(block.Header.Timestamp)
    for tx in block.Transactions:
        for trade in tx.Trades:
            row = {
                "Block_Time": when, "Block_Slot": block.Header.Slot, "Signature": b58(tx.Signature),
                "Tx_Index": tx.Index, "Tx_Success": int(tx.Status.Success), "Tx_Fee": tx.Header.Fee,
                "Fee_Payer": b58(tx.Header.FeePayer), "Instruction_Index": trade.InstructionIndex,
                "Protocol_Name": trade.Dex.ProtocolName, "Protocol_Family": trade.Dex.ProtocolFamily,
                "Program_Address": b58(trade.Dex.ProgramAddress), "Market_Address": b58(trade.Market.MarketAddress),
            }
            row.update(_side("Buy", trade.Buy))
            row.update(_side("Sell", trade.Sell))
            row.update(_where(partition, offset, pos, kafka_ms))
            out.append(row)
            pos += 1
    return out


TOPICS = {  # topic -> (row function, columns, first ORDER BY columns after Block_Time, default table)
    "trading.trades": (trading_rows, [(column, kind) for column, _, kind in fields.CORE], "TransactionHeader_Hash", "dex.trades_kafka"),
    "solana.dextrades.proto": (solana_rows, SOLANA_COLUMNS, "Signature", "dex.solana_dextrades_kafka"),
}
