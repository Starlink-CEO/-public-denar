import importlib.util
import os
import unittest
from datetime import datetime

PIPELINE = os.path.join(os.path.dirname(os.path.dirname(__file__)), "pipeline.py")
spec = importlib.util.spec_from_file_location("public_denar_pipeline", PIPELINE)
pipeline = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pipeline)


class PipelineTests(unittest.TestCase):
    def test_real_export_headers_are_mapped(self):
        headers = [
            "ProcessNumber", "ContractingInstitutionName", "Subject",
            "ContractDate", "ContractNumber", "NumberOfOffers",
            "VendorName", "AgreementStartDate", "AgreementEndDate",
            "EstimatedPrice", "ContractPriceWithoutVat", "ContractPrice",
            "BeneficialOwners", "DateOfDispatchBJN",
        ]
        mapped = pipeline.normalize_headers(headers)
        self.assertEqual(mapped["notice_id"], "ProcessNumber")
        self.assertEqual(mapped["contract_number"], "ContractNumber")
        self.assertEqual(mapped["contract_date"], "ContractDate")
        self.assertEqual(mapped["contractor"], "VendorName")
        self.assertEqual(mapped["contract_price"], "ContractPrice")
        self.assertEqual(mapped["price_without_vat"], "ContractPriceWithoutVat")

    def test_dates_and_amounts(self):
        self.assertEqual(pipeline.parse_date("2025-11-24"), datetime(2025, 11, 24))
        self.assertEqual(pipeline.parse_date("12/24/2025"), datetime(2025, 12, 24))
        self.assertEqual(pipeline.parse_number("1,234.50"), 1234.50)
        self.assertEqual(pipeline.parse_number("1.234,50"), 1234.50)

    def test_blank_vendor_never_triggers_repeat_winner(self):
        rows = [
            {"authority": "A", "contractor": "", "notice_id": f"P{i}",
             "contract_date": datetime(2025, 1, i + 1)}
            for i in range(12)
        ]
        history = pipeline.winner_history(rows)
        self.assertTrue(all(history.get(id(row), 0) == 0 for row in rows))

    def test_duplicate_lots_do_not_inflate_repeat_count(self):
        rows = []
        for i in range(10):
            for lot in range(2):
                rows.append({
                    "authority": "A", "contractor": "Vendor", "notice_id": f"P{i}",
                    "contract_date": datetime(2025, 1, 1 + i),
                })
        history = pipeline.winner_history(rows)
        self.assertEqual(history[id(rows[-1])], 10)

    def test_missing_bidders_is_not_single_bidder(self):
        row = {"bidders": None, "procedure": "", "published": None,
               "deadline": None, "value": 0, "contractor": "",
               "contract_date": None}
        self.assertEqual(pipeline.detect_flags(row, {}, {}, {}), [])

    def test_score_is_bounded(self):
        self.assertEqual(pipeline.risk_score([{"id": "single_bidder"},
                                             {"id": "repeat_winner", "p": 8}]), 45)
        self.assertLessEqual(pipeline.risk_score([{"id": "single_bidder"}] * 10), 100)

    def test_owner_parser_requires_source_status_and_exact_name(self):
        self.assertEqual(pipeline._owner_names("ИВАН ИВАНОВ,", "Договори со вистински сопственици"), ["ИВАН ИВАНОВ"])
        self.assertEqual(pipeline._owner_names("ИВАН ИВАНОВ,", "Нема информација"), [])
        self.assertEqual(pipeline._owner_names("ИВАН ИВАНОВ,", "Договори пред имплементација на вистински сопственици"), [])

    def test_company_index_links_only_exact_owner_names_across_companies(self):
        feed = [
            {"id":"1", "contractor":"Company A DOO", "beneficial_owners":"ИВАН ИВАНОВ,", "beneficial_owner_stage":"Договори со вистински сопственици", "value":100, "authority":"Institution 1"},
            {"id":"2", "contractor":"Company B DOO", "beneficial_owners":"ИВАН ИВАНОВ,", "beneficial_owner_stage":"Договори со вистински сопственици", "value":200, "authority":"Institution 2"},
            {"id":"3", "contractor":"Company C DOO", "beneficial_owners":"ПЕТАР ПЕТРОВ,", "beneficial_owner_stage":"Нема информација", "value":300, "authority":"Institution 3"},
        ]
        result = pipeline.build_company_index(feed)
        self.assertEqual(result["company_count"], 3)
        a = next(c for c in result["companies"] if c["name"] == "Company A DOO")
        self.assertEqual(a["owners"], ["ИВАН ИВАНОВ"])
        self.assertEqual(a["shared_owner_links"][0]["company_name"], "Company B DOO")
        c = next(c for c in result["companies"] if c["name"] == "Company C DOO")
        self.assertEqual(c["owners"], [])
        self.assertEqual(c["shared_owner_links"], [])


if __name__ == "__main__":
    unittest.main()
