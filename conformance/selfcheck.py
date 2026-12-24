"""Checker tests. These run without a workflow implementation."""

import unittest

from verify import cases, judge


class Checker(unittest.TestCase):
    def setUp(self):
        self.expects = {row["id"]: row["expect"] for row in cases()}

    def reject(self, key, output, started):
        with self.assertRaises(ValueError):
            judge(
                self.expects[key],
                {"status": "completed", "output": output, "started": started},
            )

    def test_inventory(self):
        official = [row for row in cases() if row["id"].startswith("ctk/")]
        self.assertEqual(len(official), 27)
        self.assertEqual(len({c["id"].split(":")[0] for c in official}), 12)
        self.assertEqual(sum(r["transport"] for r in official), 10)
        self.assertEqual(len(cases()), 45)

    def test_wrong_order_with_right_output(self):
        key = "ctk/flow.feature:34"
        result = {"colors": ["red", "green", "blue"]}
        judge(
            self.expects[key],
            {
                "status": "completed",
                "output": result,
                "started": ["setRed", "setGreen", "setBlue"],
            },
        )
        self.reject(key, result, ["setRed", "setBlue", "setGreen"])

    def test_guard_did_not_skip(self):
        key = "extra/if-skip"
        judge(
            self.expects[key],
            {
                "status": "completed",
                "output": {"result": True},
                "started": ["initialize"],
            },
        )
        self.reject(key, {"result": True}, ["initialize", "skip"])

    def test_fallthrough(self):
        self.reject(
            "ctk/switch.feature:51", {"color": "yellow"}, ["switchColor", "setRed"]
        )

    def test_type_confusion(self):
        self.reject("extra/if-skip", {"result": 1}, ["initialize"])
        self.reject("extra/stop-at-2", {"count": "2"}, ["scan", "advance"])

    def test_unconditional_loop(self):
        self.reject("extra/stop-at-2", {"count": 4}, ["scan", "advance"])

    def test_fault_detail(self):
        exp = self.expects["extra/schema-input-bad"]
        judge(
            exp,
            {
                "status": "faulted",
                "error": {**exp["error"], "detail": "bad input"},
                "started": [],
            },
        )
        with self.assertRaises(ValueError):
            judge(
                exp,
                {
                    "status": "faulted",
                    "error": {"status": 400, "type": "something_else"},
                    "started": [],
                },
            )
        self.reject("extra/schema-input-bad", {"count": 7}, ["sample"])

    def test_incomplete(self):
        for result in [
            {},
            {"status": "skipped"},
            {"status": "completed", "output": None, "started": []},
        ]:
            with self.assertRaises(ValueError):
                judge(self.expects["ctk/call.feature:109"], result)

    def test_nested_output(self):
        key = "ctk/call.feature:67"
        response = {
            "pet": {"id": 1, "name": "A", "status": "A"},
            "headers": {},
            "hasHeaders": True,
            "statusCode": 200,
        }
        judge(
            self.expects[key],
            {"status": "completed", "output": response, "started": ["getPet"]},
        )
        del response["pet"]["status"]
        self.reject(key, response, ["getPet"])

    def test_winner(self):
        self.reject(
            "ctk/branch.feature:7", {"colors": ["red", "blue"]}, ["branchWithCompete"]
        )


if __name__ == "__main__":
    unittest.main()
