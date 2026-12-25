"""Preview the JSON consumed by stg_jobs.sql without loading the warehouse."""

import argparse
import json
import sys
from urllib.parse import urlencode
from urllib.request import urlopen


def sample_jobs(title):
    params = {"limit": 100}
    if title:
        params["title"] = title
    seen = set()
    received = 0
    while True:
        url = "https://api.thejobsapi.com/v1/demo/jobs?" + urlencode(params)
        with urlopen(url, timeout=20) as response:
            page = json.load(response)
        yield from page["jobs"]
        received += len(page["jobs"])
        cursor = page.get("next_cursor")
        if not cursor or received >= page["sample"]["size"]:
            return
        if cursor in seen:
            raise ValueError("Repeated sample cursor")
        seen.add(cursor)
        params["cursor"] = cursor


def staging_job(job):
    location = next(iter(job.get("locations") or []), {})
    pay = job.get("salary") or {}
    if pay.get("currency") != "USD":
        pay = {}
    return {
        "job_id": str(job["id"]),
        "job_uid": f"thejobsapi:{job['id']}",
        "job_title": job["title"],
        "job_publisher": job.get("source"),
        "employer_name": job["organization"],
        "job_description": job.get("description_text"),
        "job_city": location.get("city"),
        "job_state": location.get("state"),
        "job_country": job["country"],
        "job_min_salary": pay.get("min") or None,
        "job_max_salary": pay.get("max"),
        "job_salary_string": None,
        "job_salary_period": pay.get("period"),
        "job_posted_at_datetime_utc": job.get("posted_at"),
        "job_employment_type": next(iter(job.get("employment_types") or []), None),
        "job_is_remote": job.get("remote"),
        "job_apply_link": job.get("apply_url") or job.get("url"),
    }


def preview(jobs, title):
    postings = {}
    skipped = 0
    for job in jobs:
        if job.get("id") is None or not job.get("organization") or not job.get("title"):
            skipped += 1
            continue
        row = staging_job(job)
        postings[row["job_uid"], row["employer_name"]] = row
    return {"parameters": {"query": title}, "data": list(postings.values())}, skipped


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--title", default="", help="Filter the US sample by job title")
    args = parser.parse_args()
    try:
        result, skipped = preview(sample_jobs(args.title), args.title)
    except (OSError, ValueError, KeyError) as exc:
        sys.exit(f"Cannot build staging preview: {exc}")
    print(f"{len(result['data'])} unique postings, {skipped} missing required fields", file=sys.stderr)
    print(json.dumps(result, indent=2))
