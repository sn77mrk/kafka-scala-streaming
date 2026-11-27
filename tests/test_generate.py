import json, sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "producer"))
from generate import generate


def test_generator_is_deterministic():
    assert generate()[0] == generate()[0]


def test_seeded_defects_have_the_expected_shape():
    msgs, exp = generate()
    assert len(msgs) == exp["total_messages"] == 2000 + 10 + 1
    broken = 0
    for _, text in msgs:
        try: json.loads(text)
        except ValueError: broken += 1
    assert broken == 20
    big = [m for _, m in msgs if '"PAYBIG' in m]
    assert len(big) == 3 and sum('"amount": "5000"' in m for m in big) == 1
    assert sum(1 for _, m in msgs if '"payment_id": "PAYFAST' in m) == 6
