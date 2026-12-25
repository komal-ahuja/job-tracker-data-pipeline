import re
import unittest
from pathlib import Path

from preview_staging import preview


class StagingPreviewTest(unittest.TestCase):
    def test_matches_staging_fields_and_preserves_employer_grain(self):
        job = {"id": 7, "title": "Engineer", "organization": "Example",
               "country": "US", "remote": False, "url": "https://example.org/7"}
        jobs = [job, job, dict(job, organization="Other"), dict(job, organization=None)]
        result, skipped = preview(jobs, "Engineer")
        self.assertEqual(skipped, 1)
        self.assertEqual(result["parameters"]["query"], "Engineer")
        self.assertEqual(len(result["data"]), 2)
        row = result["data"][0]
        model = Path(__file__).resolve().parents[1] / "dbt/models/staging/stg_jobs.sql"
        self.assertEqual(set(row), set(re.findall(r"job:(\w+)::", model.read_text())))
        self.assertEqual(row["job_uid"], "thejobsapi:7")
        self.assertIs(row["job_is_remote"], False)
        self.assertIsNone(row["job_min_salary"])
        self.assertEqual(row["job_apply_link"], job["url"])

    def test_weekly_ceiling_has_no_invented_floor(self):
        job = {"id": 8, "title": "Engineer", "organization": "Example",
               "country": "US", "url": "https://example.org/8",
               "salary": {"min": 0, "max": 1500, "period": "WEEK", "currency": "USD"}}
        result, _ = preview([job], "")
        row = result["data"][0]
        self.assertIsNone(row["job_min_salary"])
        self.assertEqual(row["job_max_salary"], 1500)
        self.assertEqual(row["job_salary_period"], "WEEK")
