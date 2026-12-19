import json, os, subprocess
ROOT = os.path.join(os.path.dirname(__file__), "..")
def run_node(expr):
    out = subprocess.run(["node", "--input-type=module", "-e", expr],
                         capture_output=True, text=True, cwd=ROOT, timeout=30)
    assert out.returncode == 0, out.stderr
    return json.loads(out.stdout)
def test_demo_pipeline_semantics():
    r = run_node("import {runPipeline,sampleEvents} from './demo/api/_pipeline.js';"
                 "console.log(JSON.stringify(runPipeline(sampleEvents(60,4,1,7))))")
    assert r["produced"] == 65 and r["processed"] == 60
    assert r["dlq"] == 4 and r["duplicates_skipped"] == 1
    assert r["consumer_lag_after"] == 0 and sum(r["partition_counts"]) == 65
    assert all(e["errors"] for e in r["dlq_entries"])
def test_demo_custom_events_validation():
    r = run_node("import {runPipeline} from './demo/api/_pipeline.js';"
                 "console.log(JSON.stringify(runPipeline([{event_id:'x'}])))")
    assert r["processed"] == 0 and r["dlq"] == 1
