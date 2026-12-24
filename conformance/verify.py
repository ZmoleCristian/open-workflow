"""Small independent black-box checker for the Open Workflow 1.1.0 calibration pack."""

import argparse
import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent


def cases():
    official = json.loads((ROOT / "calibration/ctk.json").read_text())
    extra = json.loads((ROOT / "calibration/extra.json").read_text())
    rows = official + extra
    if (
        len(official),
        sum(c["transport"] for c in official),
        len(extra),
        len({c["id"] for c in rows}),
    ) != (27, 10, 18, 45):
        raise ValueError("incomplete or duplicated case inventory")
    return rows


def equal(got, want):
    if type(got) is not type(want):
        return type(got) in (float, int) and type(want) in (float, int) and got == want
    if type(want) is list:
        return len(want) == len(got) and all(equal(a, b) for a, b in zip(got, want))
    if type(want) is dict:
        return got.keys() == want.keys() and all(
            equal(got[k], v) for k, v in want.items()
        )
    return got == want


def check(ok, message):
    if not ok:
        raise ValueError(message)


def field(obj, path):
    for part in path.split("."):
        check(type(obj) is dict and part in obj, f"missing property {path}")
        obj = obj[part]
    return obj


def judge(expected, reply):
    check(type(reply) is dict, "expected a JSON object")
    check(
        reply.get("status") == expected["status"],
        f"expected {expected['status']}, got {reply.get('status')}",
    )
    if expected["status"] == "completed":
        check("output" in reply, "missing output, use null for null output")
        out = reply["output"]
        if "output" in expected:
            check(equal(out, expected["output"]), "output mismatch")
        for path in expected.get("fields", []):
            field(out, path)
        for path, want in expected.get("values", {}).items():
            check(equal(field(out, path), want), f"wrong value at {path}")
        for path, n in expected.get("lengths", {}).items():
            values = field(out, path)
            check(
                type(values) is list and len(values) == n,
                f"wrong array length at {path}",
            )
    else:
        err = reply.get("error")
        check(type(err) is dict and bool(err), "missing workflow error")
        for k, want in expected.get("error", {}).items():
            check(equal(field(err, k), want), f"wrong error.{k}")
    trace = reply.get("started")
    check(
        type(trace) is list and all(isinstance(s, str) and s for s in trace),
        "missing or invalid started trace",
    )
    if expected["status"] == "completed":
        check(bool(trace), "empty trace for completed workflow")
    for key, index in [("first", 0), ("last", -1)]:
        if key in expected:
            check(trace and trace[index] == expected[key], f"wrong {key} task")
    for name in expected.get("never", []):
        check(name not in trace, f"unexpected execution of {name}")
    for later, earlier in expected.get("after", []):
        check(
            later in trace
            and earlier in trace
            and trace.index(later) > trace.index(earlier),
            f"{later} must follow {earlier}",
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--list", action="store_true")
    parser.add_argument(
        "--full",
        action="store_true",
        help="include all 10 transport cases, requires a fixture-backed adapter",
    )
    parser.add_argument("--timeout", type=float, default=10)
    parser.add_argument("adapter", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.adapter
    if command[:1] == ["--"]:
        command = command[1:]
    if not (args.list or command):
        parser.error("pass --list or -- /absolute/path/to/adapter")
    if args.timeout <= 0:
        parser.error("timeout must be positive")
    groups = {"ctk-local": [0, 0], "ctk-transport": [0, 0], "extra": [0, 0]}
    for c in cases():
        group = (
            "extra"
            if c["id"].startswith("extra/")
            else "ctk-transport"
            if c["transport"]
            else "ctk-local"
        )
        if args.list:
            print(group, c["id"], c.get("title", ""))
            continue
        if not args.full and group == "ctk-transport":
            continue
        groups[group][1] += 1
        request = dict(
            c["request"], transport="fixture" if c.get("transport") else "none"
        )
        if c.get("transport"):
            request["fixtures"] = json.loads(
                (ROOT / "calibration/fixtures.json").read_text()
            )
        try:
            proc = subprocess.run(
                command,
                check=False,
                input=json.dumps(request) + "\n",
                text=True,
                capture_output=True,
                timeout=args.timeout,
            )
            check(proc.returncode == 0, f"adapter exited {proc.returncode}")
            reply = json.loads(proc.stdout)
            judge(c["expect"], reply)
        except (ValueError, KeyError, TypeError, subprocess.TimeoutExpired) as error:
            print("FAIL", c["id"], str(error)[:200])
        else:
            groups[group][0] += 1
            print("PASS", c["id"])
    if args.list:
        return 0
    for group, (passed, run) in groups.items():
        print(
            f"{group}: {passed}/{run}" if run else f"{group}: 10 excluded in local mode"
        )
    return int(any(p != n for p, n in groups.values()))


if __name__ == "__main__":
    sys.exit(main())
