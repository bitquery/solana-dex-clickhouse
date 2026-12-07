-- The ClickHouse Kafka engine reads trading.trades with no Python.
-- Tested on ClickHouse 25.8 on 7 December 2026. Run consume.py once first: it creates dex.trades_kafka,
-- whose columns the target table copies. Then:
--   1. Copy the market/*.proto files of https://github.com/bitquery/streaming_protobuf into the
--      server's format_schemas folder, so that format_schemas/market/trades.proto exists.
--   2. Replace YOUR_USER and YOUR_PASSWORD. The group name must start with your user name.
-- A new group starts at the oldest message the topic holds (72 hours back when we measured).

CREATE TABLE dex.kafka_queue (
    Time UInt64,
    `Trades.Transaction.Chain.Id` Array(String),
    `Trades.Transaction.Block.Timestamp` Array(Int64),
    `Trades.Transaction.TransactionHeader.Hash` Array(String),
    `Trades.Transaction.TransactionHeader.Index` Array(UInt32),
    `Trades.Transaction.TransactionHeader.FeePayer` Array(String),
    `Trades.Transaction.TransactionHeader.Fee` Array(Float64),
    `Trades.Side` Array(String),
    `Trades.Amounts.Base` Array(Float64),
    `Trades.Amounts.Quote` Array(Float64),
    `Trades.Price` Array(Float64),
    `Trades.PriceInUsd` Array(Float64),
    `Trades.AmountsInUsd.Base` Array(Float64),
    `Trades.AmountsInUsd.Quote` Array(Float64),
    `Trades.Trader.Address` Array(String),
    `Trades.Pair.Token.Address` Array(String),
    `Trades.Pair.Token.Symbol` Array(String),
    `Trades.Pair.QuoteToken.Address` Array(String),
    `Trades.Pair.QuoteToken.Symbol` Array(String),
    `Trades.Pair.Market.Protocol` Array(String),
    `Trades.Pair.Market.ProtocolFamily` Array(String),
    `Trades.Pair.Market.Program` Array(String),
    `Trades.Pair.Pool.Address` Array(String)
) ENGINE = Kafka
SETTINGS kafka_broker_list = 'rpk0.bitquery.io:9092,rpk1.bitquery.io:9092,rpk2.bitquery.io:9092',
    kafka_topic_list = 'trading.trades', kafka_group_name = 'YOUR_USER-clickhouse-engine',
    kafka_format = 'ProtobufSingle', kafka_schema = 'market/trades.proto:TradesMessage',
    kafka_security_protocol = 'sasl_plaintext', kafka_sasl_mechanism = 'SCRAM-SHA-512',
    kafka_sasl_username = 'YOUR_USER', kafka_sasl_password = 'YOUR_PASSWORD',
    kafka_num_consumers = 1, kafka_max_block_size = 65536
;

-- The target has the columns of dex.trades_kafka, the table consume.py creates.
CREATE TABLE dex.trades_kafka_engine AS dex.trades_kafka ENGINE = MergeTree PARTITION BY toDate(Block_Time)
ORDER BY (Block_Time, TransactionHeader_Hash, kafka_partition, kafka_offset, kafka_pos);

CREATE MATERIALIZED VIEW dex.kafka_queue_mv TO dex.trades_kafka_engine AS
SELECT toDateTime(ts, 'UTC') AS Block_Time, hash AS TransactionHeader_Hash, idx AS TransactionHeader_Index, 0 AS TradeIndex, side AS Side,
    base AS Amounts_Base, quote AS Amounts_Quote, price AS Price, pusd AS PriceInUsd, ubase AS AmountsInUsd_Base, uquote AS AmountsInUsd_Quote,
    trader AS Trader_Address, payer AS TransactionHeader_FeePayer, fee AS TransactionHeader_Fee,
    tok AS Pair_Token_Address, toksym AS Pair_Token_Symbol, qtok AS Pair_QuoteToken_Address, qsym AS Pair_QuoteToken_Symbol,
    proto AS Pair_Market_Protocol, fam AS Pair_Market_ProtocolFamily, prog AS Pair_Market_Program, pool AS Pair_Pool_Address,
    _partition AS kafka_partition, _offset AS kafka_offset, toUInt32(pos - 1) AS kafka_pos, _timestamp_ms AS kafka_time
FROM dex.kafka_queue
ARRAY JOIN `Trades.Transaction.Chain.Id` AS chain, `Trades.Transaction.Block.Timestamp` AS ts, `Trades.Transaction.TransactionHeader.Hash` AS hash, `Trades.Transaction.TransactionHeader.Index` AS idx, `Trades.Transaction.TransactionHeader.FeePayer` AS payer, `Trades.Transaction.TransactionHeader.Fee` AS fee, `Trades.Side` AS side, `Trades.Amounts.Base` AS base, `Trades.Amounts.Quote` AS quote,
    `Trades.Price` AS price, `Trades.PriceInUsd` AS pusd, `Trades.AmountsInUsd.Base` AS ubase, `Trades.AmountsInUsd.Quote` AS uquote, `Trades.Trader.Address` AS trader, `Trades.Pair.Token.Address` AS tok, `Trades.Pair.Token.Symbol` AS toksym, `Trades.Pair.QuoteToken.Address` AS qtok, `Trades.Pair.QuoteToken.Symbol` AS qsym,
    `Trades.Pair.Market.Protocol` AS proto, `Trades.Pair.Market.ProtocolFamily` AS fam, `Trades.Pair.Market.Program` AS prog, `Trades.Pair.Pool.Address` AS pool, arrayEnumerate(`Trades.Price`) AS pos
WHERE chain = 'bid:solana'
;
