"""Bitquery calls for Solana DEX trades (`Trading { Trades }`). The access token comes from BITQUERY_TOKEN.

Paging rule, measured on 4 Dec 2026:
- A window is half-open in whole seconds: `since` the start, `before` the end. `till` includes its
  second, so two windows written with `till` return the boundary second twice.
- A query with no `limit` returns at most 25,000 rows and reports no error. Ask `count` first, then
  the rows with a `limit` above the count. A page passes only if rows == count.
- A window that ends less than 60 seconds before now can be short, and its `count` is short too.
  No read here ends that close to the present."""
import http.client
import json
import os
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

HTTP_URL = "https://streaming.bitquery.io/graphql"
WS_URL = "wss://streaming.bitquery.io/graphql"
SETTLE = timedelta(seconds=60)     # the API can still be adding rows to a second this recent
PAGE = timedelta(seconds=60)       # about 25,000 whole-market rows; one page fits in memory
LIMIT_HEADROOM = 1.1


class AccessRefused(Exception):
    """Bitquery refused the access token."""


class NotSettled(Exception):
    """The window ends too close to the present to be read safely."""


def token():
    value = os.environ.get("BITQUERY_TOKEN")
    if not value:
        raise AccessRefused("Set BITQUERY_TOKEN to your Bitquery access token.")
    return value


def post(query, tries=5):
    """One GraphQL call. Returns (data["Trading"], bytes of the reply).
    Retries what can pass on a second try: HTTP 429 and 5xx, a network error, a reply cut while it
    was read. Anything else raises at once with the reason."""
    body, last = json.dumps({"query": query}).encode(), "no try was made"
    for attempt in range(tries):
        if attempt:
            time.sleep(min(60, 2 ** attempt))
        request = urllib.request.Request(HTTP_URL, data=body, headers={
            "Content-Type": "application/json", "Authorization": "Bearer " + token()})
        try:
            with urllib.request.urlopen(request, timeout=120) as reply:
                raw = reply.read()
        except urllib.error.HTTPError as error:
            if error.code in (401, 403):
                raise AccessRefused("Bitquery refused the access token (HTTP %d)." % error.code)
            if error.code == 429 or error.code >= 500:
                last = "HTTP %d" % error.code
                continue
            raise RuntimeError("Bitquery answered HTTP %d: %s" % (error.code, error.read().decode(errors="replace")[:300]))
        except (OSError, http.client.HTTPException) as error:     # URLError, time-outs, TLS and socket errors are all OSError
            last = "%s: %s" % (type(error).__name__, error)      # includes a reply cut while it was read
            continue
        try:
            parsed = json.loads(raw)
        except ValueError:
            last = "a reply that is not whole JSON"
            continue
        if parsed.get("errors") or not (parsed.get("data") or {}).get("Trading"):   # a GraphQL error arrives with HTTP 200
            raise RuntimeError("Bitquery error: " + json.dumps(parsed.get("errors"))[:500])
        return parsed["data"]["Trading"], len(raw)
    raise RuntimeError("Bitquery gave no usable answer in %d tries; the last problem was %s" % (tries, last))


def stamp(moment):
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def where(since=None, before=None, family=None, tokens=None, network="bid:solana"):
    """The `where` clause shared by queries and the subscription. `family` and `tokens` come from
    `fields.parse_slice`, which has checked their characters.
    A token matches on either side of the pair. Which token the API lists as `Pair.Token` and which
    as `Pair.QuoteToken` can differ from one API node to the next, so a filter on one side returns a
    different set of trades from call to call."""
    market = 'NetworkBid:{is:%s}' % json.dumps(network)
    if family:
        market += ' ProtocolFamily:{is:%s}' % json.dumps(family)
    parts = ["Pair:{Market:{%s}}" % market]
    if tokens:
        listed = json.dumps(list(tokens))
        parts.append("any:[{Pair:{Token:{Address:{in:%s}}}} {Pair:{QuoteToken:{Address:{in:%s}}}}]" % (listed, listed))
    if since is not None:
        parts.append('Block:{Time:{since:"%s" before:"%s"}}' % (stamp(since), stamp(before)))
    return " ".join(parts)


def subscription(selection, family=None, tokens=None):
    return "subscription { Trading { Trades(where:{%s}) { %s } } }" % (where(family=family, tokens=tokens), selection)


def check_settled(before, now=None):
    now = now or datetime.now(timezone.utc)
    if before > now - SETTLE:
        raise NotSettled("the window ends at %s, less than %d seconds before now" % (stamp(before), SETTLE.total_seconds()))


def count(since, before, **slice_):
    data, _ = post("{ Trading { Trades(where:{%s}) { count } } }" % where(since, before, **slice_))
    return int(data["Trades"][0]["count"]) if data["Trades"] else 0


def read_window(since, before, selection, stats=None, **slice_):
    """Every row of [since, before), by the paging rule. `stats` (a dict) collects calls and bytes.
    The row call asks for more rows than the count, so a reply as long as the limit means the count
    was stale or the reply was cut: the window is then read again in two halves."""
    check_settled(before)
    stats = stats if stats is not None else {}
    expected = count(since, before, **slice_)
    stats["calls"] = stats.get("calls", 0) + 1
    if expected == 0:
        return []
    limit = int(expected * LIMIT_HEADROOM) + 10
    data, size = post("{ Trading { Trades(limit:{count:%d} where:{%s}) { %s } } }" % (limit, where(since, before, **slice_), selection))
    stats["calls"] += 1
    stats["bytes"] = stats.get("bytes", 0) + size
    rows = data["Trades"]
    if len(rows) == expected:
        return rows
    if before - since <= timedelta(seconds=1):
        raise RuntimeError("second %s returned %d rows against a count of %d" % (stamp(since), len(rows), expected))
    stats["halved"] = stats.get("halved", 0) + 1
    middle = since + timedelta(seconds=int((before - since).total_seconds()) // 2)
    return read_window(since, middle, selection, stats, **slice_) + read_window(middle, before, selection, stats, **slice_)


def windows(since, before, step=PAGE):
    """Half-open windows of `step` that tile [since, before)."""
    start = since
    while start < before:
        end = min(start + step, before)
        yield start, end
        start = end
