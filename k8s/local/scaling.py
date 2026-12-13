"""Compare the forecast validator at fixed replica counts in the K3d demo."""
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import sys
import time
from uuid import uuid4

here = Path(__file__).resolve().parent
kube = str(here / "kube.sh")
probe = (here / "kafka_trial.py").read_text()
count = int(sys.argv[2]) if len(sys.argv) > 2 else 30000


def k(*args, data=None, timeout=120):
    return subprocess.check_output([kube, *args], text=True, input=data, timeout=timeout)


def deploy(name, replicas, run, helper=False):
    labels = {"app": name, "experiment": run}
    container = dict(name="client", image="openaq-validator:scaling", imagePullPolicy="Never",
                     env=[dict(name="KAFKA_BOOTSTRAP_SERVERS", value="kafka:9092")],
                     resources=dict(requests=dict(cpu="100m", memory="96Mi"),
                                    limits=dict(cpu="2" if helper else "1", memory="384Mi")))
    if helper:
        container["command"] = ["sleep", "1800"]
    else:
        container["args"] = ["--in", name+"-in", "--out", name+"-out", "--dlq", name+"-dlq",
                             "--group", name, "--max-records", "500"]
    template = dict(metadata=dict(labels=labels), spec=dict(automountServiceAccountToken=False,
                    enableServiceLinks=False, containers=[container]))
    manifest = dict(apiVersion="apps/v1", kind="Deployment", metadata=dict(name=name, labels=labels),
                    spec=dict(replicas=replicas, selector=dict(matchLabels=labels), template=template))
    k("create", "-f", "-", data=json.dumps(manifest))
    k("rollout", "status", "deploy/"+name, "--timeout=90s")


def resources(name):
    stats = json.loads(k("get", "--raw", "/api/v1/nodes/k3d-openaq-server-0/proxy/stats/summary"))
    return {p["podRef"]["name"]: dict(cpu_ns=p["cpu"]["usageCoreNanoSeconds"],
                                       bytes=p["memory"]["workingSetBytes"], timestamp=p["cpu"]["time"])
            for p in stats["pods"] if p["podRef"]["name"].startswith(name + "-")}


def compare(folder):
    run = "scaling-" + uuid4().hex[:8]
    helper = run + "-probe"
    result = dict(run=run, utc=datetime.now(timezone.utc).isoformat(), trials=[])
    print(run, flush=True)
    try:
        deploy(helper, 1, run, True)
        for replicas in (1, 2):
            name = f"{run}-{replicas}"

            def cmd(mode, n=replicas):
                return ["exec", "-i", "deploy/"+helper, "--", "python", "-", mode, name, str(n), str(count)]

            k(*cmd("prepare"), data=probe)
            deploy(name, replicas, run)
            print("Ready", name, flush=True)
            stats = []
            with subprocess.Popen([kube, *cmd("trial")], text=True, stdin=subprocess.PIPE,
                                  stdout=subprocess.PIPE) as proc:
                proc.stdin.write(probe)
                proc.stdin.close()
                deadline = time.monotonic() + 250
                while proc.poll() is None:
                    if time.monotonic() > deadline:
                        proc.terminate()
                        raise TimeoutError(name)
                    stats.append(resources(name))
                    time.sleep(1)
                if proc.returncode:
                    raise RuntimeError(name)
                trial = json.loads(proc.stdout.read().splitlines()[-1])
            trial.update(replicas=replicas, resources=stats)
            print(name, trial["msg_s"], trial["assignment"], flush=True)
            if replicas == 2:
                start = time.monotonic()
                k("scale", "deploy/"+name, "--replicas=1")
                trial["remaining"] = json.loads(k(*cmd("members", 1), data=probe))
                trial["scale_in_s"] = round(time.monotonic()-start, 3)
            trial["outputs"] = json.loads(k(*cmd("verify"), data=probe, timeout=210))
            print(trial["outputs"], flush=True)
            k("scale", "deploy/"+name, "--replicas=0")
            k("wait", "--for=delete", "pod", "-l", "app="+name, "--timeout=60s")
            result["trials"].append(trial)
            folder.write_text(json.dumps(result, indent=2)+"\n")
        if len({t["sha256"] for t in result["trials"]}) != 1:
            raise ValueError("Different input payloads")
    finally:
        k("delete", "deployment", "-l", "experiment="+run, "--ignore-not-found", "--timeout=80s")


if __name__ == "__main__":
    target = Path(sys.argv[1])
    if target.exists():
        raise FileExistsError(target)
    compare(target)
