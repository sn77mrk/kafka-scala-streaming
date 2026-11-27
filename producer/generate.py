"""Deterministic payment generator with known, seeded defects (so tests and the demo can assert exact numbers)."""
from __future__ import annotations
import json, random
from datetime import datetime, timedelta, timezone

CATEGORIES = ["grocery", "fuel", "restaurants", "transport", "online_shop", "pharmacy"]
CURRENCIES = ["PLN", "EUR", "USD", "GBP"]
START = datetime(2026, 11, 26, 10, 0, 0, tzinfo=timezone.utc)


def _msg(pid, acc, cat, amount, cur, ts):
    return json.dumps({"payment_id": pid, "account_id": acc, "merchant_category": cat, "amount": str(amount),
                       "currency": cur, "country": "PL", "channel": "card",
                       "event_ts": ts.strftime("%Y-%m-%dT%H:%M:%SZ")})


def generate(n: int = 2000, seed: int = 7) -> tuple[list[tuple[str, str]], dict]:
    """Return ([(key, json_text)], expected) where expected lists the seeded counts."""
    rng = random.Random(seed)
    out: list[tuple[str, str]] = []
    for i in range(n):
        ts = START + timedelta(seconds=int(i * 2400 / n))           # spread over 40 minutes
        acc = f"ACC{rng.randint(1, 300):04d}"
        out.append((acc, _msg(f"PAY{i:06d}", acc, rng.choice(CATEGORIES), round(rng.uniform(3, 900), 2), rng.choice(CURRENCIES), ts)))
    exp = {"valid": n}
    # defects replace existing messages at fixed positions
    def put(idx, key, text):
        out[idx] = (key, text)
    for k, i in enumerate(range(100, 100 + 20)):                  # 20 malformed JSON
        put(i, f"BAD{k}", "{broken json " + str(k))
    for k, i in enumerate(range(200, 200 + 15)):                  # 15 non-numeric amounts
        put(i, "ACCBAD", _msg(f"PAYBAD{k}", "ACCBAD", "fuel", "n/a", "PLN", START + timedelta(minutes=5)))
    for k, i in enumerate(range(300, 300 + 10)):                  # 10 unsupported currency
        put(i, "ACCCUR", _msg(f"PAYCUR{k}", "ACCCUR", "fuel", 10, "XYZ", START + timedelta(minutes=6)))
    exp["rejects"] = 45
    big = [("ACCBIG1", 6000), ("ACCBIG2", 5000), ("ACCBIG3", 12000)]   # 3 large payments
    for k, (acc, amt) in enumerate(big):
        put(400 + k, acc, _msg(f"PAYBIG{k}", acc, "online_shop", amt, "PLN", START + timedelta(minutes=10, seconds=k)))
    exp["large_amount_alerts"] = 3
    for j in range(6):                                              # one velocity burst: 6 payments in 30 s
        put(500 + j, "ACCFAST", _msg(f"PAYFAST{j}", "ACCFAST", "restaurants", 25, "PLN", START + timedelta(minutes=12, seconds=j * 5)))
    exp["velocity_alerts"] = 1
    for k in range(10):                                             # 10 duplicates (at-least-once delivery)
        out.append(out[600 + k])
    exp["duplicates_sent"] = 10
    # a late event far in the future moves the watermark so that earlier windows close
    out.append(("ACCLATE", _msg("PAYLATE", "ACCLATE", "grocery", 1, "PLN", START + timedelta(hours=2))))
    exp["total_messages"] = len(out)
    return out, exp
