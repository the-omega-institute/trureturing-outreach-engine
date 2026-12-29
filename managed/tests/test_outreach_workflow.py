from pathlib import Path
import re
import unittest


class OutreachWorkflowTests(unittest.TestCase):
    def test_coordinator_records_job_start_and_bounds_checkout_and_cold_build(self):
        workflow = (Path(__file__).resolve().parents[2] / '.github/workflows/outreach-control.yml').read_text()
        coordinator, delivery = workflow.split('\n  delivery:', 1)
        first_step = coordinator.split('    steps:\n', 1)[1].split('\n      - ', 1)[0]
        self.assertIn('OUTREACH_COORDINATOR_JOB_STARTED_AT=$(date +%s)', first_step)
        self.assertIn('>> "$GITHUB_ENV"', first_step)
        timeout = int(re.search(r'^    timeout-minutes: (\d+)$', coordinator, re.M)[1])
        tick = coordinator.split("Run coordinator tick", 1)[1].split("run: python3 -m managed.hosted control", 1)[0]
        self.assertIn(f"OUTREACH_COORDINATOR_JOB_TIMEOUT_SECONDS: '{60 * timeout}'", tick)
        self.assertIn("OUTREACH_SAVE_RESERVE_SECONDS: ${{ vars.OUTREACH_SAVE_RESERVE_SECONDS || '360' }}", tick)
        self.assertNotIn('OUTREACH_SAVE_RESERVE_SECONDS', delivery)
        checkout = coordinator.split('name: Prepare data', 1)[1].split('\n      - ', 1)[0]
        self.assertIn("OUTREACH_CHECKOUT_BUDGET_SECONDS: '150'", checkout)
        self.assertIn('python3 -m managed.hosted checkout', checkout)
        build = coordinator.split('name: Build native creation-recovery admission', 1)[1].split('\n      - ', 1)[0]
        self.assertRegex(build, r'(?m)^        timeout-minutes: 5$')
        self.assertIn('cargo build --locked --release --bin outreach-creation-recovery', build)
        self.assertNotIn('OUTREACH_COORDINATOR_JOB_STARTED_AT', delivery)
        self.assertNotIn('OUTREACH_CHECKOUT_BUDGET_SECONDS', delivery)

    def test_both_delivery_jobs_start_the_budget_before_checkout_and_build(self):
        workflows = Path(__file__).resolve().parents[2] / '.github/workflows'
        for path, job in [('outreach-control.yml', 'delivery'), ('short-notes.yml', 'deliver')]:
            with self.subTest(workflow=path):
                delivery = (workflows / path).read_text().split(f'\n  {job}:', 1)[1]
                self.assertIn('timeout-minutes: 18', delivery)
                first_step = delivery.split('    steps:\n', 1)[1].split('\n      - ', 1)[0]
                self.assertIn('SHORT_NOTE_JOB_STARTED_AT=$(date +%s)', first_step)
                self.assertIn('>> "$GITHUB_ENV"', first_step)
                self.assertIn('python3 -m managed.hosted notes', delivery)

    def test_tick_reconciles_receipts_nonfatally_without_running_author_watch(self):
        workflow = (Path(__file__).resolve().parents[2] / '.github' / 'workflows' /
                    'outreach-control.yml').read_text()
        self.assertIn('name: Reconcile receipts', workflow)
        receipt_step = workflow.split('name: Reconcile receipts', 1)[1]
        receipt_step = receipt_step.split('name: Synchronize feed', 1)[0]
        self.assertIn('continue-on-error: true', receipt_step)
        self.assertNotIn('managed.arxiv_watch', workflow)
        self.assertEqual(25 + 15 + 5 + 5 + 3 + 2, 55)
        self.assertIn('health-history=5s', receipt_step)

    def test_all_optional_coordinator_steps_have_budgeted_timeouts(self):
        workflow = (Path(__file__).resolve().parents[2] / '.github/workflows' / 'outreach-control.yml').read_text()
        coordinator = workflow.split('  coordinator:', 1)[1].split('\n  delivery:', 1)[0]
        self.assertIn('timeout-minutes: 18', coordinator)
        bounds = {}
        for step in coordinator.split('      - name: ')[1:]:
            if 'continue-on-error: true' in step:
                timeout = re.search(r'^        timeout-minutes: (\d+)$', step, re.M)
                self.assertIsNotNone(timeout, step.splitlines()[0])
                bounds[step.splitlines()[0]] = int(timeout[1])
        self.assertEqual(bounds, {'Build direct-note helper when enabled': 1,
                                  'Reconcile receipts': 1, 'Synchronize feed': 2})
        quota = coordinator.split('name: GitHub quota at tick end', 1)[1]
        self.assertIn('timeout-minutes: 1', quota)
        # Post-tick steps share whatever time is left after the ledger is safe.
        self.assertLess(coordinator.index('Run coordinator tick'), coordinator.index('Reconcile receipts'))
        self.assertLess(coordinator.index('Reconcile receipts'), coordinator.index('Synchronize feed'))


if __name__ == '__main__':
    unittest.main()
