"""The columns of the local table and where each one comes from in `Trading { Trades }`.

One list drives the GraphQL selection, the Parquet schema, the ClickHouse table and the row mapping."""
import hashlib
import re
from datetime import datetime, timedelta, timezone

# (column, GraphQL path, ClickHouse type)
CORE = [
    ("Block_Time", "Block.Time", "DateTime('UTC')"),
    ("TransactionHeader_Hash", "TransactionHeader.Hash", "String"),
    ("TransactionHeader_Index", "TransactionHeader.Index", "UInt32"),
    ("TradeIndex", "TradeIndex", "UInt32"),
    ("Side", "Side", "LowCardinality(String)"),
    ("Amounts_Base", "Amounts.Base", "Float64"),
    ("Amounts_Quote", "Amounts.Quote", "Float64"),
    ("Price", "Price", "Float64"),
    ("PriceInUsd", "PriceInUsd", "Float64"),
    ("AmountsInUsd_Base", "AmountsInUsd.Base", "Float64"),
    ("AmountsInUsd_Quote", "AmountsInUsd.Quote", "Float64"),
    ("Trader_Address", "Trader.Address", "String"),
    ("TransactionHeader_FeePayer", "TransactionHeader.FeePayer", "String"),
    ("TransactionHeader_Fee", "TransactionHeader.Fee", "Float64"),
    ("Pair_Token_Address", "Pair.Token.Address", "String"),
    ("Pair_Token_Symbol", "Pair.Token.Symbol", "String"),
    ("Pair_QuoteToken_Address", "Pair.QuoteToken.Address", "LowCardinality(String)"),
    ("Pair_QuoteToken_Symbol", "Pair.QuoteToken.Symbol", "LowCardinality(String)"),
    ("Pair_Market_Protocol", "Pair.Market.Protocol", "LowCardinality(String)"),
    ("Pair_Market_ProtocolFamily", "Pair.Market.ProtocolFamily", "LowCardinality(String)"),
    ("Pair_Market_Program", "Pair.Market.Program", "LowCardinality(String)"),
    ("Pair_Pool_Address", "Pair.Pool.Address", "String"),
]
KEY = ("TransactionHeader_Hash", "TradeIndex")     # identifies a trade; the source can return a key more than once


def selection(fields=CORE):
    """The GraphQL selection set for a field list, e.g. `Block{Time} Pair{Token{Address Symbol}}`."""
    tree = {}
    for _, path, _ in fields:
        node = tree
        for part in path.split("."):
            node = node.setdefault(part, {})

    def render(node):
        return " ".join(name + ("{" + render(child) + "}" if child else "") for name, child in node.items())
    return render(tree)


_TIME = re.compile(r"^(\d{4}-\d\d-\d\d)[T ](\d\d:\d\d:\d\d)(?:\.\d+)?\s*(Z|[+-]\d\d:?\d\d)$")


def block_second(text):
    """Block time as a whole second in UTC. A query sends `2026-12-04T08:00:00Z`; the stream adds a
    fraction of any length (`2026-12-04T10:34:03.4Z`). The fraction is cut, not rounded, so both map
    to one value. Parsed by hand: `datetime.fromisoformat` before Python 3.11 refuses these forms."""
    match = _TIME.match(text.strip())
    if not match:
        raise ValueError("block time %r is not a UTC time such as 2026-12-04T08:00:00Z" % text)
    day, clock, zone = match.groups()
    moment = datetime.strptime(day + " " + clock, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
    if zone != "Z":
        sign = 1 if zone[0] == "+" else -1
        digits = zone[1:].replace(":", "")
        moment -= sign * timedelta(hours=int(digits[:2]), minutes=int(digits[2:]))
    return moment


def parse_slice(family=None, tokens=None):
    """The slice of the market the three scripts share: {"family": ..., "tokens": [...]}.
    `tokens` is the text after --tokens. An option given with nothing in it is refused, because an
    empty filter would mean the whole market."""
    out = {"family": None, "tokens": None}
    if family is not None:
        family = family.strip()
        if not family or not re.fullmatch(r"[A-Za-z0-9_.-]+", family):
            raise ValueError("--family needs one DEX protocol family name, for example Pumpswap")
        out["family"] = family
    if tokens is not None:
        addresses = [t.strip() for t in tokens.split(",")]
        if not addresses or any(not re.fullmatch(r"[1-9A-HJ-NP-Za-km-z]{32,44}", t) for t in addresses):
            raise ValueError("--tokens needs token addresses separated by commas, with no empty entry")
        out["tokens"] = sorted(set(addresses))
    return out


def slice_name(slice_):
    """A short, stable name for a slice, for file names and notes."""
    if not slice_["family"] and not slice_["tokens"]:
        return "all"
    text = "family=%s tokens=%s" % (slice_["family"] or "", ",".join(slice_["tokens"] or []))
    return "slice-" + hashlib.sha256(text.encode()).hexdigest()[:10]


def map_row(row, fields=CORE):
    """One API row (from a query or from the stream) to a dict of column values.
    The stream sends null for some groups and whole-number floats as integers: both are handled here."""
    out = {}
    for column, path, kind in fields:
        value = row
        for part in path.split("."):
            value = value.get(part) if isinstance(value, dict) else None
        if column == "Block_Time":
            if value is None:
                raise ValueError("a row has no Block.Time")
            out[column] = block_second(value)
        elif kind.startswith("UInt"):
            out[column] = int(value or 0)
        elif kind.startswith("Float"):
            out[column] = float(value or 0)
        else:
            out[column] = "" if value is None else str(value)
    if not out["TransactionHeader_Hash"]:
        raise ValueError("a row has no transaction hash")
    return out


def key_of(row):
    return (row["TransactionHeader_Hash"], row["TradeIndex"])
