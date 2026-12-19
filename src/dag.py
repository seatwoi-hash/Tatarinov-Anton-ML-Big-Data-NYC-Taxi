"""Capture live Spark UI pages of a separate, untimed DAG demonstration."""
import json
from urllib.request import urlopen
from playwright.sync_api import sync_playwright
from bench import OUT, disk, query, source
from storage import session


def capture(s, browser, name, frame, label):
    disk("dag_" + name)
    sc = s.sparkContext
    sc.setJobGroup(name, label)
    result = query(frame)
    rows = result.collect()
    ids = sc.statusTracker().getJobIdsForGroup(name)
    job = max(ids)
    info = sc.statusTracker().getJobInfo(job)
    assert info.status == "SUCCEEDED"
    ui = sc.uiWebUrl
    with urlopen(f"{ui}/api/v1/applications/{sc.applicationId}/sql") as response:
        sql = next(r for r in json.load(response) if job in r.get("successJobIds", []))
    print(name, job, list(info.stageIds), sql["id"], flush=True)
    (OUT / f"{name}_plan.txt").write_text(result._jdf.queryExecution().executedPlan().toString())
    page = browser.new_page(viewport={"width": 1440, "height": 940}, device_scale_factor=1.25)
    page.set_default_timeout(12000)
    page.goto(f"{ui}/jobs/job/?id={job}", wait_until="networkidle")
    if not page.locator("#dag-viz-graph svg").is_visible():
        page.get_by_text("DAG Visualization", exact=False).first.click()
    page.locator("#dag-viz-graph svg").first.wait_for()
    page.mouse.move(1100, 250)
    page.locator(".tooltip").first.wait_for(state="hidden")
    page.screenshot(path=str(OUT / f"{name}_dag.png"), full_page=True)
    page.goto(f"{ui}/SQL/execution/?id={sql['id']}", wait_until="networkidle")
    page.locator("svg").first.wait_for()
    page.screenshot(path=str(OUT / f"{name}_sql.png"), full_page=True)
    page.close()
    return dict(job=job, stages=list(info.stageIds), sql=sql["id"], trips=sum(r.rides for r in rows))


if __name__ == "__main__":
    spark = session(4, ui=True, app="NYC Taxi 2024")
    try:
        # Keep shuffle and reduce stages in the same job for the screenshot.
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        spark.conf.set("spark.sql.files.minPartitionNum", 4)
        spark.conf.set("spark.sql.files.maxPartitionBytes", 32 * 1024**2)
        with sync_playwright() as pw:
            browser = pw.chromium.launch(channel="chrome", headless=True)
            data = {"application": spark.sparkContext.applicationId, "adaptive": False}
            for key, label in [("orc_zstd", "2024 | ORC ZSTD | Pickups by zone and hour"),
                               ("prune_dec", "December | Partition pruning | Pickups by zone and hour")]:
                data[key] = capture(spark, browser, key, source(spark, key), label)
            browser.close()
            (OUT / "dag.json").write_text(json.dumps(data, indent=2))
    finally:
        spark.stop()
