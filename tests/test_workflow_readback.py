"""Execute the actual n8n Code node and trace its first-readback review branch.

Requires Node.js for vm execution; does not need Google OAuth or a running n8n.
"""
from __future__ import annotations

import json
from pathlib import Path
import shutil
import subprocess
import unittest


ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = ROOT / "workflows" / "orders-ledger-google-sheets.json"
NODE_RUNNER = r"""
const vm = require('node:vm');
let input = '';
process.stdin.setEncoding('utf8');
process.stdin.on('data', chunk => input += chunk);
process.stdin.on('end', () => {
  const {workflow, rows, request} = JSON.parse(input);
  const byName = new Map(workflow.nodes.map(node => [node.name, node]));
  const count = byName.get('Count Orders read-back');
  if (!count || count.type !== 'n8n-nodes-base.code') throw Error('Count Orders node missing');
  const sandbox = {
    $input: {all: () => rows.map(json => ({json}))},
    $: name => {
      if (name !== 'Normalize Request') throw Error('unexpected node read: ' + name);
      return {first: () => ({json: request})};
    },
    Number, String,
  };
  const output = vm.runInNewContext(`(function(){${count.parameters.jsCode}\n})()`, sandbox, {timeout: 2000});
  const actual = output[0].json;
  const expectedMatches = rows.filter(row => String(row.order_id ?? '') === request.order_id);
  const selected = actual.verified_single ? 0 : 1;
  const branch = workflow.connections['Exactly one matching row?'].main[selected];
  if (!branch || branch.length !== 1) throw Error('first read-back branch ambiguous');
  const target = branch[0].node;
  const next = workflow.connections[target]?.main?.[0]?.[0]?.node;
  const after = workflow.connections[next]?.main?.[0]?.[0]?.node;
  const result = {
    verified_single: actual.verified_single,
    matching_count: actual.matching_count,
    order_count: actual.order_count,
    matchingRows: expectedMatches.length,
    route: [target, next, after],
    ledgerUpdate: byName.get(target)?.parameters?.columns?.value?.state ?? null,
  };
  process.stdout.write(JSON.stringify(result));
});
"""


class FirstReadbackRegressionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.node = shutil.which("node")
        if cls.node is None:
            raise RuntimeError("Node.js is required to execute the workflow's actual JavaScript")
        cls.workflow = json.loads(WORKFLOW.read_text(encoding="utf-8"))
        cls.request = {
            "order_id": "order-2", "amount": 100,
            "operation_key": "create:order-2", "attempt_id": "attempt-1",
        }

    def run_first_readback(self, rows: list[dict]) -> dict:
        proc = subprocess.run(
            [self.node, "-e", NODE_RUNNER],
            input=json.dumps({"workflow": self.workflow, "rows": rows, "request": self.request}),
            capture_output=True, text=True, timeout=10, check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        return json.loads(proc.stdout)

    def assert_review(self, rows: list[dict], count: int) -> None:
        value = self.run_first_readback(rows)
        self.assertIs(value["verified_single"], False)
        self.assertEqual(value["order_count"], count)
        self.assertEqual(value["route"], [
            "Mark Ledger NEEDS_REVIEW", "UNRESOLVED read-back result",
            "Respond UNRESOLVED read-back",
        ])
        self.assertEqual(value["ledgerUpdate"], "NEEDS_REVIEW")
        self.assertNotIn("Mark Ledger COMMITTED", value["route"])
        self.assertNotIn("Append Orders", value["route"])

    def test_duplicate_matching_rows_fail_verification_and_route_to_review(self) -> None:
        matching = {"order_id": "order-2", "amount": 100,
                    "operation_key": "create:order-2", "attempt_id": "attempt-1"}
        self.assert_review([matching, dict(matching)], 2)

    def test_wrong_amount_fails_verification_and_routes_to_review(self) -> None:
        self.assert_review([{"order_id": "order-2", "amount": 200,
                             "operation_key": "create:order-2", "attempt_id": "attempt-1"}], 1)

    def test_wrong_attempt_fails_verification_and_routes_to_review(self) -> None:
        self.assert_review([{"order_id": "order-2", "amount": 100,
                             "operation_key": "create:order-2", "attempt_id": "attempt-other"}], 1)

    def test_exact_row_positive_control_commits(self) -> None:
        value = self.run_first_readback([dict(self.request)])
        self.assertIs(value["verified_single"], True)
        self.assertEqual(value["matching_count"], 1)
        self.assertEqual(value["route"], [
            "Mark Ledger COMMITTED", "COMMITTED result", "Respond COMMITTED",
        ])
        self.assertEqual(value["ledgerUpdate"], "COMMITTED")


if __name__ == "__main__":
    unittest.main(verbosity=2)
