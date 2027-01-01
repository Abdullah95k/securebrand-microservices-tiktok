#!/usr/bin/env python3
"""Checks the chart's alerts while components are paused
(components.<name>.paused): an alert that would fire just because its
component has no pods is left out, every other rule stays exactly as in
files/alerts.yaml, and with nothing paused the file is shipped unchanged.
Usage: check-paused-alerts.py [HELM]"""
import subprocess
import sys

import yaml

CHART = "deploy/helm/tks"
SCHEDULER = {"TksSchedulerNoLeader", "TksCostNotPriced"}
ACCOUNT = {"TksAccountUncheckedLong", "TksAccountRefreshOverdue", "TksChecksMissingWindow"}
CRAWLERS = ["crawler-account", "crawler-post", "crawler-thread", "crawler-retry"]
CASES = [  # the components paused, the alerts left out
    ([], set()),
    (["scheduler"], SCHEDULER),
    (["signer"], {"TksSignerUnreachable"}),
    (["crawler-account"], ACCOUNT),
    (["crawler-post", "crawler-thread"], set()),
    (CRAWLERS, ACCOUNT | {"TksOnDemandLag"}),
    (["canary", "media-downloader"], set()),
    (["scheduler", "canary", "signer", "media-downloader"] + CRAWLERS,
     SCHEDULER | ACCOUNT | {"TksSignerUnreachable", "TksOnDemandLag"}),
    (["backup"], {"TksBackupMissing"}),  # backup.suspend, not a component
]


def groups(helm, paused):
    cmd = [helm, "template", "tks", CHART, "--set", "alerts.enabled=true", "-s", "templates/prometheusrule.yaml"]
    for name in paused:
        cmd += ["--set", "backup.suspend=true" if name == "backup" else f"components.{name}.paused=true"]
    return yaml.safe_load(subprocess.run(cmd, check=True, capture_output=True, text=True).stdout)["spec"]["groups"]


def main(helm):
    with open(f"{CHART}/files/alerts.yaml") as f:
        source = yaml.safe_load(f)["groups"]
    names = {r.get("alert") for g in source for r in g["rules"]}
    errs = []
    for paused, out in CASES:
        if out - names:
            errs.append(f"not in files/alerts.yaml: {sorted(out - names)}")
        want = [{**g, "rules": [r for r in g["rules"] if r.get("alert") not in out]} for g in source]
        got = groups(helm, paused)
        if got != want:
            left = names - {r.get("alert") for g in got for r in g["rules"]}
            errs.append(f"paused {paused}: left out {sorted(left)}, want {sorted(out)} and every other rule unchanged")
    for e in errs:
        print(e, file=sys.stderr)
    if not errs:
        print(f"paused alerts: {len(CASES)} cases pass")
    return bool(errs)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1] if len(sys.argv) > 1 else "helm"))
