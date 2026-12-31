import unittest
from datetime import datetime
import pipeline as P

class RepeatTest(unittest.TestCase):
    def test_competition_dropped(self):
        base = {"authority": "A", "subject": "Fuel 2025", "cpv": "09100000", "contractor": "X"}
        old = dict(base, notice_id="1", bidders=3, contract_date=datetime(2025, 1, 1))
        new = dict(base, notice_id="2", bidders=1, subject="Fuel 2026", contract_date=datetime(2026, 1, 1))
        history = P.repeat_history([old, new])
        self.assertEqual(history[id(new)][1:], (1, 1))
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


class RepublicationSummaryTest(unittest.TestCase):
    def test_cancelled_twice_then_single_bidder(self):
        import tempfile, os
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "r.csv")
            with open(path, "w", encoding="utf-8") as f:
                f.write(
                    "case_id;process_number;published;deadline;outcome;cancel_reason;bidders;winner;estimated_value;procedure;requirements;source_url\n"
                    "a;1/2026;01.01.2026;20.01.2026;cancelled;no acceptable bid;X|Y|Z;;100;open;ISO 9001;https://example.org/1\n"
                    "a;2/2026;01.02.2026;10.02.2026;поништен;budget;X|Y;;100;open;ISO 9001 + local warehouse;https://example.org/2\n"
                    "a;3/2026;01.03.2026;08.03.2026;awarded;;X;X;120;open;ISO 9001 + local warehouse;https://example.org/3\n")
            rounds = P.load_rounds(path)["3/2026"]
        summary = P.republication_summary(rounds, "X")
        self.assertEqual(summary["publications"], 3)
        self.assertEqual(summary["cancelled_without_winner"], 2)
        self.assertEqual(summary["earlier_bidders"], ["X", "Y", "Z"])
        self.assertEqual(summary["disappeared_bidders"], ["Y", "Z"])
        self.assertEqual(summary["final_bidders"], ["X"])
        changed = [c["changed"] for c in summary["changes"]]
        self.assertTrue(any("requirements" in c for c in changed))
        self.assertTrue(any("estimated_value" in c for c in changed))
        self.assertTrue(any("days_to_bid" in c for c in changed))

    def test_risk_scales_with_cancelled_rounds(self):
        one = [{"id": "single_bidder"}, {"id": "republished_single", "p": 1}]
        two = [{"id": "single_bidder"}, {"id": "republished_single", "p": 2}]
        self.assertEqual(P.risk_score(one), 55)
        self.assertEqual(P.risk_score(two), 60)


class CompanyPeriodTest(unittest.TestCase):
    def test_count_value_and_period_cover_same_contracts(self):
        feed = [
            {"contractor": "Acme DOO", "value": 100, "authority": "A",
             "contract_date": "05.01.2025", "beneficial_owners": "", "beneficial_owner_stage": ""},
            {"contractor": "Acme DOO", "value": 250, "authority": "B",
             "contract_date": "17.07.2026", "beneficial_owners": "", "beneficial_owner_stage": ""},
            {"contractor": "Acme DOO", "value": 50, "authority": "B",
             "contract_date": "", "beneficial_owners": "", "beneficial_owner_stage": ""},
        ]
        index = P.build_company_index(feed)
        company = index["companies"][0]
        self.assertEqual(company["contracts_count"], 3)
        self.assertEqual(company["total_recorded_value"], 400)
        self.assertEqual(company["first_contract_date"], "05.01.2025")
        self.assertEqual(company["last_contract_date"], "17.07.2026")
        self.assertEqual(company["undated_contracts_count"], 1)
        self.assertEqual(index["dataset_first_contract_date"], "05.01.2025")
        self.assertEqual(index["dataset_last_contract_date"], "17.07.2026")


class LiveMatchTest(unittest.TestCase):
    def _row(self, **kw):
        base = {"authority": "Општина Велес", "subject": "Изведба на катна гаража",
                "bidders": 1, "contract_date": datetime(2026, 2, 13),
                "notice_id": "23277/2025", "contractor": "X", "value": 100}
        base.update(kw)
        return base

    def _canc(self, **kw):
        base = {"CiName": "Општина Велес", "SubjectForCancellation": "Изведба на катна гаража (втор пат)",
                "DateForAnnouncement": "2025-12-17T10:00:00", "ProcessNumber": "20090/2025",
                "InformationForReasonForCancellation": "не е поднесена ниту една понуда",
                "Id": "abc"}
        base.update(kw)
        return base

    def test_cancelled_then_single_bidder_matches(self):
        row = self._row()
        matched = P.match_republications([row], [self._canc()])
        self.assertEqual(len(matched[id(row)]), 1)
        self.assertEqual(matched[id(row)][0]["cancel_reason"],
                         "не е поднесена ниту една понуда")

    def test_intervening_award_breaks_chain(self):
        row = self._row()
        other = self._row(notice_id="11111/2025", bidders=3,
                          contract_date=datetime(2026, 1, 10))
        matched = P.match_republications([row, other], [self._canc()])
        self.assertNotIn(id(row), matched)

    def test_month_chunks_cover_window(self):
        chunks = P._month_chunks(18, today=datetime(2026, 12, 31))
        self.assertEqual(len(chunks), 6)
        self.assertEqual(chunks[0][1], datetime(2026, 12, 31))
        self.assertLess(chunks[-1][0], datetime(2025, 7, 1))


class ArchiveTest(unittest.TestCase):
    def test_merge_archive_keeps_all_years(self):
        import tempfile
        old = P.ARCHIVE_DIR
        P.ARCHIVE_DIR = tempfile.mkdtemp()
        try:
            def row(year, n):
                return {"notice_id": f"{n}/{year}", "contract_number": str(n),
                        "contractor": "X", "contract_date": datetime(year, 5, 1),
                        "value": 10, "authority": "A", "subject": "S"}
            P.merge_contract_archive([row(2015, 1), row(2026, 2)])
            rows = P.merge_contract_archive([row(2026, 2), row(2026, 3)])
            self.assertEqual(len(rows), 3)
            self.assertEqual(sorted(r["contract_date"].year for r in rows),
                             [2015, 2026, 2026])
        finally:
            P.ARCHIVE_DIR = old


class InvestigationTest(unittest.TestCase):
    def test_similarity_confidence_levels(self):
        self.assertEqual(P.match_confidence(1.0), "strong")
        self.assertEqual(P.match_confidence(0.8), "possible")
        self.assertEqual(P.match_confidence(0.6), "weak")
        self.assertIsNone(P.match_confidence(0.4))
        sim = P._subject_similarity("Набавка на медицинска опрема за болница",
                                    "Набавка на медицинска опрема")
        self.assertGreater(sim, 0.5)

    def test_elevated_pattern(self):
        rounds = [
            {"outcome": "cancelled", "process_number": "1/2026",
             "published": "01.01.2026", "deadline": "01.03.2026",
             "bidders": ["A", "B", "C", "D"], "requirements": "ISO 9001",
             "estimated_value": "100", "procedure": "open",
             "match_confidence": "strong"},
            {"outcome": "cancelled", "process_number": "2/2026",
             "published": "01.05.2026", "deadline": "01.06.2026",
             "bidders": ["A", "B", "C"], "requirements": "ISO 9001",
             "estimated_value": "100", "procedure": "open",
             "match_confidence": "strong"},
            {"outcome": "awarded", "process_number": "3/2026",
             "published": "01.08.2026", "deadline": "15.08.2026",
             "bidders": ["A"], "winner": "A",
             "requirements": "ISO 9001; ISO 14001; local warehouse",
             "estimated_value": "150", "procedure": "open"},
        ]
        inv = P.investigation_summary(rounds, "A")
        self.assertEqual(inv["level"], "elevated")
        self.assertEqual(inv["unsuccessful"], 2)
        self.assertEqual(inv["disappeared"], ["B", "C", "D"])
        self.assertIn("requirements", inv["material_changes"])
        self.assertIn("estimated_value", inv["material_changes"])
        self.assertIn("submission_deadline", inv["material_changes"])
        self.assertEqual(inv["match_confidence"], "strong")

    def test_single_cancellation_is_review(self):
        rounds = [
            {"outcome": "cancelled", "bidders": [], "match_confidence": "strong",
             "published": "01.01.2026", "deadline": "01.02.2026"},
            {"outcome": "awarded", "bidders": ["A"], "winner": "A",
             "published": "01.04.2026", "deadline": "01.05.2026"},
        ]
        self.assertEqual(P.investigation_summary(rounds, "A")["level"], "review")


class AntiCorruptionIndicatorsTest(unittest.TestCase):
    def _row(self, **kw):
        base = {"bidders": 1, "procedure": "отворена постапка", "value": 100,
                "estimated_value": 100, "contractor": "Фирма ДОО",
                "authority": "Општина X", "subject": "Набавка на опрема",
                "contract_date": P.datetime(2026, 6, 1),
                "beneficial_owners": "Име Презиме", "notice_id": "1/2026"}
        base.update(kw)
        return base

    def test_price_flags(self):
        flags = {f["id"] for f in P.detect_flags(
            self._row(value=120, estimated_value=100), {}, {}, {})}
        self.assertIn("above_estimate", flags)
        flags = {f["id"] for f in P.detect_flags(
            self._row(value=99, estimated_value=100), {}, {}, {})}
        self.assertIn("price_at_estimate", flags)

    def test_identical_bids_and_owner_opacity(self):
        flags = {f["id"] for f in P.detect_flags(
            self._row(bidders=3, highest_offer=50, lowest_offer=50,
                      value=20_000_000, estimated_value=None,
                      beneficial_owners=""), {}, {}, {})}
        self.assertIn("identical_bids", flags)
        self.assertIn("owner_opacity", flags)

    def test_split_and_capture(self):
        rows = [self._row(contract_date=P.datetime(2026, 6, d), value=100)
                for d in (1, 5, 9)]
        rows += [self._row(contractor="Друга ДОО", subject="Друго нешто",
                           contract_date=P.datetime(2026, 7, d), value=10)
                 for d in (1, 3)]
        ctx = P.contextual_flags(rows)
        ids = {f["id"] for v in ctx.values() for f in v}
        self.assertIn("split_purchase", ids)
        self.assertIn("authority_capture", ids)
