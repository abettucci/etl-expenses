import unittest
from datetime import date

import receipt_parts

TODAY = date(2026, 12, 6)


def item(name, price):
    return {"item_name": name, "item_total_price": price}


HEADER = {"merchant_name": "Coto", "transaction_date": "2026-12-04", "transaction_time": "19:38",
          "total_amount": None, "line_items": [item("Leche", 1500.0), item("Pan", 900.0)]}


class ReceiptPartsTests(unittest.TestCase):
    def test_invented_header_values_are_dropped(self):
        photo = receipt_parts.clean({"merchant_name": "supermercado", "transaction_date": "2023-10-01",
                                     "transaction_time": "12:00"}, today=TODAY)
        self.assertEqual((photo["merchant_name"], photo["transaction_date"], photo["transaction_time"]), (None, None, None))

    def test_future_and_unreadable_dates_are_not_accepted(self):
        for value in ["2027-01-01", "04/12/2026", None, "ayer"]:
            self.assertIsNone(receipt_parts.valid_date(value, today=TODAY))
        self.assertEqual(receipt_parts.valid_date("2026-09-17 20:50:00", today=TODAY), "2026-09-17")

    def test_continuation_photo_inherits_date_and_merchant(self):
        second = receipt_parts.clean({"merchant_name": "supermercado", "transaction_date": "2023-10-01",
                                      "total_amount": 4000.0, "line_items": [item("Yerba", 1600.0)]}, today=TODAY)
        ticket = receipt_parts.add_photo(receipt_parts.add_photo(None, HEADER), second)
        self.assertEqual((ticket["merchant_name"], ticket["transaction_date"], ticket["total_amount"]), ("Coto", "2026-12-04", 4000.0))
        self.assertEqual(len(ticket["line_items"]), 3)

    def test_header_photo_sent_last_still_sets_the_date(self):
        footer = receipt_parts.clean({"line_items": [item("Yerba", 1600.0)], "total_amount": 4000.0}, today=TODAY)
        ticket = receipt_parts.add_photo(footer, HEADER)
        self.assertEqual(ticket["transaction_date"], "2026-12-04")

    def test_overlap_is_removed_but_repeated_purchases_stay(self):
        first = {"line_items": [item("Agua", 500.0), item("Agua", 500.0), item("Pan", 900.0)]}
        second = {"line_items": [item("pan", 900.0), item("Queso", 3000.0)]}
        ticket = receipt_parts.add_photo(first, second)
        self.assertEqual([i["item_name"] for i in ticket["line_items"]], ["Agua", "Agua", "Pan", "Queso"])

    def test_missing_date_uses_today_and_says_so(self):
        ticket, assumed = receipt_parts.finish({"line_items": [item("Pan", 900.0)]}, today=TODAY)
        self.assertEqual((ticket["transaction_date"], ticket["total_amount"], assumed), ("2026-12-06", 900.0, True))
        self.assertFalse(receipt_parts.finish(HEADER, today=TODAY)[1])


if __name__ == "__main__":
    unittest.main()
