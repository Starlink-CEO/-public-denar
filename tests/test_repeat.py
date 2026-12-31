import unittest
from datetime import datetime
import pipeline as P

class RepeatTest(unittest.TestCase):
    def test_competition_dropped(self):
        base = {"authority": "A", "subject": "Fuel 2025", "cpv": "09100000", "contractor": "X"}
        old = dict(base, notice_id="1", bidders=3, contract_date=datetime(2025, 1, 1))
        new = dict(base, notice_id="2", bidders=1, subject="Fuel 2026", contract_date=datetime(2026, 1, 1))
        history = P.repeat_history([old, new])
        self.assertEqual(history[id(new)][1], 1)
        self.assertEqual(history[id(old)][1], 0)


class RoundsTest(unittest.TestCase):
    def test_cancelled_then_awarded(self):
        import tempfile, os
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "r.csv")
            with open(path, "w", encoding="utf-8") as f:
                f.write("case_id;process_number;published;outcome;bidders\n"
                        "a;2/2026;01.03.2026;awarded;X\n"
                        "a;1/2026;01.01.2026;cancelled;X|Y\n")
            rounds = P.load_rounds(path)
        self.assertEqual([r["process_number"] for r in rounds["2/2026"]], ["1/2026", "2/2026"])
        self.assertEqual(rounds["2/2026"][0]["bidders"], ["X", "Y"])
