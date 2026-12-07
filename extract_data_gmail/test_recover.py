import unittest

import recover

RULES = {'bank_sender': 'avisos@banco', 'bank_transfer': 'Aviso de transferencia', 'bank_payments': ['Pagaste'],
         'market_senders': ['super@x'], 'market_subject': 'ticket', 'mp_senders': ['info@mp'], 'mp_transfer': 'transferencia fue enviada'}
MAILS = {
    '1': {'sender': 'Banco <avisos@banco>', 'subject': 'Pagaste $10'},
    '2': {'sender': 'avisos@banco', 'subject': 'Pagaste $20'},
    '3': {'sender': 'avisos@banco', 'subject': 'Aviso de transferencia'},
    '4': {'sender': 'avisos@banco', 'subject': 'Promoción'},
}


class RecoveryTests(unittest.TestCase):
    def run_it(self, load, *, existing=(), done=None, time_left=99, failing=()):
        self.processed, done = [], set() if done is None else done
        budget = [time_left]

        def process(kind, mail):
            budget[0] -= 1
            if mail['subject'] in failing:
                return False
            self.processed.append(mail['subject'])
            return True

        return recover.run(since={'bank_payments': '2026/11/13', 'bank_transfers': '2026/11/03'}, load=load, rules=RULES,
                           list_ids=lambda query: list(MAILS), read=MAILS.get, loaded_ids=lambda kind, column: set(existing),
                           is_done=done.__contains__, process=process, mark_done=done.add, has_time=lambda: budget[0] > 0)

    def test_preview_counts_and_loads_nothing(self):
        report = self.run_it(False)
        self.assertEqual(report['kinds']['bank_payments']['pending'], 2)
        self.assertEqual(report['kinds']['bank_transfers']['pending'], 1)
        self.assertEqual(self.processed, [])

    def test_running_twice_does_not_load_twice(self):
        done = set()
        self.run_it(True, done=done)
        self.assertEqual(len(self.processed), 3)
        report = self.run_it(True, done=done)
        self.assertEqual(self.processed, [])
        self.assertEqual(report['kinds']['bank_transfers']['already_loaded'], 1)

    def test_what_is_already_in_the_warehouse_is_skipped(self):
        report = self.run_it(True, existing=['1'])
        self.assertEqual(report['kinds']['bank_payments']['already_loaded'], 1)

    def test_it_stops_when_time_runs_out_and_says_so(self):
        report = self.run_it(True, time_left=1)
        self.assertFalse(report['complete'])
        self.assertEqual(report['kinds']['bank_payments']['pending'], 1)

    def test_failures_are_not_marked_as_done(self):
        done = set()
        report = self.run_it(True, done=done, failing={'Pagaste $20'})
        self.assertEqual(report['kinds']['bank_payments']['failed'], 1)
        self.assertNotIn('2', done)

    def test_dates_are_required(self):
        with self.assertRaises(ValueError):
            recover.validate_since({'bank_payments': 'ayer'})


if __name__ == '__main__':
    unittest.main()
