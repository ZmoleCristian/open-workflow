# /// script
# requires-python = ">=3.10"
# dependencies = ["gherkin-official==43.1.2", "pyyaml>=6,<7", "jsonschema>=4,<5"]
# ///
"""Translate the pinned CTK into per-scenario assertions. Unknown steps fail import."""

import json
import re
from pathlib import Path

import yaml
from gherkin.parser import Parser
from jsonschema import Draft202012Validator

here = Path(__file__).resolve().parent
up = here.parent / "upstream"
validator = Draft202012Validator(
    yaml.safe_load((up / "schema/workflow.yaml").read_text())
)
cases = []
steps = 0
for path in sorted((up / "ctk/features").glob("*.feature")):
    doc = Parser().parse(path.read_text())
    for item in doc["feature"]["children"]:
        sc = item["scenario"]
        loc = f"{path.name}:{sc['location']['line']}"
        req = {"children": [], "input": {}}
        exp = {}
        executed = 0
        for st in sc["steps"]:
            steps += 1
            text = st["text"]
            if text == "a workflow with definition:":
                req["definition"] = st["docString"]["content"]
            elif text == "given the workflow input is:":
                req["input"] = yaml.safe_load(st["docString"]["content"])
            elif text == "the workflow is executed":
                executed += 1
            elif text in ("the workflow should complete", "the workflow should fault"):
                exp["status"] = "completed" if text.endswith("complete") else "faulted"
            elif text in (
                "the workflow should complete with output:",
                "the workflow should fault with error:",
            ):
                fault = text.endswith("error:")
                exp["status"] = "faulted" if fault else "completed"
                exp["error" if fault else "output"] = yaml.safe_load(
                    st["docString"]["content"]
                )
            elif text.startswith("the workflow output should have properties "):
                fields = re.findall(r"'([^']+)'", text)
                assert fields
                exp.setdefault("fields", []).extend(fields)
            elif m := re.fullmatch(
                r"the workflow output should have a '(.+)' property with value:", text
            ):
                exp.setdefault("values", {})[m[1]] = yaml.safe_load(
                    st["docString"]["content"]
                )
            elif m := re.fullmatch(
                r"the workflow output should have a '(.+)' property containing (\d+) items",
                text,
            ):
                exp.setdefault("lengths", {})[m[1]] = int(m[2])
            elif m := re.fullmatch(r"(\S+) should run (first|last)", text):
                exp[m[2]] = m[1]
            elif m := re.fullmatch(r"(\S+) should run after (\S+)", text):
                exp.setdefault("after", []).append([m[1], m[2]])
            else:
                raise ValueError(f"{loc}: unknown step {text!r}")
        assert executed == 1 and "status" in exp and "definition" in req
        definition = yaml.safe_load(req["definition"])
        validator.validate(definition)
        transport = bool(
            re.search(
                r"^\s*call:\s+(http|openapi)\s*$", req["definition"], re.MULTILINE
            )
        )
        cases.append(
            {
                "id": "ctk/" + loc,
                "title": sc["name"],
                "transport": transport,
                "request": req,
                "expect": exp,
            }
        )
extra = json.loads((here / "extra.json").read_text())
for c in extra:
    for s in [c["request"]["definition"], *c["request"]["children"]]:
        validator.validate(yaml.safe_load(s))
assert len(cases) == 27 and steps == 131 and len(extra) == 18
assert len({c["id"] for c in cases + extra}) == len(cases + extra)
print(
    f"{len(cases)} CTK scenarios, {steps} Gherkin steps, {sum(c['transport'] for c in cases)} transport scenarios, {len(extra)} extra cases"
)
(here / "ctk.json").write_text(json.dumps(cases, indent=2) + "\n")
