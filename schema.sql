-- Solana DEX trades from Bitquery `Trading { Trades }`, core fields. Made by `python3 ch.py`.
-- `source` says where a row came from: 'history' (a backfill file), 'stream' or 'gap' (a read by query
-- after a reconnect or restart). No TTL: your copy keeps what you load. The pair (TransactionHeader_Hash,
-- TradeIndex) identifies a trade, but the API can return one pair more than once, so the table does not
-- enforce it.
CREATE DATABASE IF NOT EXISTS dex;

CREATE TABLE IF NOT EXISTS dex.trades (
    Block_Time DateTime('UTC'),
    TransactionHeader_Hash String,
    TransactionHeader_Index UInt32,
    TradeIndex UInt32,
    Side LowCardinality(String),
    Amounts_Base Float64,
    Amounts_Quote Float64,
    Price Float64,
    PriceInUsd Float64,
    AmountsInUsd_Base Float64,
    AmountsInUsd_Quote Float64,
    Trader_Address String,
    TransactionHeader_FeePayer String,
    TransactionHeader_Fee Float64,
    Pair_Token_Address String,
    Pair_Token_Symbol String,
    Pair_QuoteToken_Address LowCardinality(String),
    Pair_QuoteToken_Symbol LowCardinality(String),
    Pair_Market_Protocol LowCardinality(String),
    Pair_Market_ProtocolFamily LowCardinality(String),
    Pair_Market_Program LowCardinality(String),
    Pair_Pool_Address String,
    source LowCardinality(String)
) ENGINE = MergeTree
PARTITION BY toDate(Block_Time)
ORDER BY (Block_Time, TransactionHeader_Hash, TradeIndex);
