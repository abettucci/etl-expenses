"""The Telegram photo flow: always ask, join the photos, load only once."""
import json
import time
import unittest
from decimal import Decimal
from unittest.mock import patch

from test_voice_expense_flow import FakeTable, load_lambda_module

agent = load_lambda_module()
TODAY = agent._argentina_today().isoformat()
HEADER = {"merchant_name": "Coto", "transaction_date": TODAY, "total_amount": None,
          "line_items": [{"item_name": "Leche", "item_total_price": 1500.0}]}
FOOTER = {"merchant_name": "supermercado", "transaction_date": "2023-10-01", "total_amount": 2400.0,
          "line_items": [{"item_name": "Pan", "item_total_price": 900.0}]}


class ReceiptFlowTests(unittest.TestCase):
    def setUp(self):
        self.table = FakeTable()
        self.loaded = []
        self.sent = []
        for item in [
            patch.object(agent, "dynamo", type("D", (), {"Table": lambda _self, _name: self.table})()),
            patch.object(agent, "download_telegram_photo", return_value=b"x"),
            patch.object(agent, "upload_image_to_s3", side_effect=["a.jpg", "b.jpg", "c.jpg"]),
            patch.object(agent, "receipt_data_to_dataframe", side_effect=lambda data: data),
            patch.object(agent, "load_receipt_to_bigquery", side_effect=lambda data, _bq: self.loaded.append(data) or 2),
            patch.object(agent, "send_telegram_message", side_effect=lambda *a, **k: self.sent.append(a[1])),
        ]:
            item.start()
            self.addCleanup(item.stop)

    def send(self, extracted):
        with patch.object(agent, "extract_receipt_data", return_value=dict(extracted)):
            return agent.process_telegram_photo({"photo": [{"file_id": "f"}]}, None, 1)[0]

    def test_every_photo_asks_and_nothing_is_loaded_yet(self):
        whole_ticket = dict(HEADER, total_amount=1500.0)
        reply = self.send(whole_ticket)
        self.assertTrue(reply.startswith("📄"))
        self.assertIn("más fotos", reply)
        self.assertEqual(self.loaded, [])

    def test_two_photos_load_once_with_the_ticket_date(self):
        self.send(HEADER)
        self.send(FOOTER)
        ticket = json.loads(self.table.item["partial_data"])
        agent.process_complete_ticket(ticket, None, 2)
        self.assertEqual(len(self.loaded), 1)
        loaded = self.loaded[0]
        self.assertEqual((loaded["merchant_name"], loaded["transaction_date"], loaded["total_amount"]), ("Coto", TODAY, 2400.0))
        self.assertEqual(len(loaded["line_items"]), 2)

    def test_a_forgotten_ticket_is_saved_when_a_new_one_starts(self):
        self.send(HEADER)
        self.table.item["created_at"] = Decimal(str(time.time() - agent.MULTI_PHOTO_IDLE_SECONDS - 5))
        reply = self.send(FOOTER)
        self.assertEqual(len(self.loaded), 1)
        self.assertEqual(self.loaded[0]["merchant_name"], "Coto")
        self.assertIn("Foto 1 recibida", reply)
        self.assertTrue(self.sent)


if __name__ == "__main__":
    unittest.main()
