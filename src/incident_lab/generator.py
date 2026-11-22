"""Deterministic generator of job postings shaped like the Jobs Index.

Fields: job_id, company, title, location, workplace, posted_at, first_seen_at,
last_seen_at, source, salary.  Same seed -> byte-identical output, so incidents and
tests are reproducible.  All companies are fictional.
"""

from __future__ import annotations

import hashlib
import json
import random
from collections.abc import Iterable
from datetime import datetime, timedelta, timezone

UTC = timezone.utc

COMPANIES = [
    "Acme Pagamentos", "Banco Horizonte", "Varejo Sol", "LogiBR", "SaudeMais",
    "AgroDados", "Fintech Ipê", "Mercado Aurora", "EduNuvem", "TransLog Sul",
    "Seguros Atlântico", "Telco Pampa", "Energia Verde", "InsurTech Caju", "Data Jangada",
    "Mobilidade Já", "Food Express", "Imóveis Alto", "Cripto Norte", "Games Tupã",
]
TITLES = [
    "Data Engineer", "Senior Data Engineer", "Analytics Engineer", "Data Platform Engineer",
    "Engenheiro de Dados Pleno", "Engenheiro de Dados Sênior", "Machine Learning Engineer",
    "Data Architect", "Big Data Engineer", "DataOps Engineer",
]
LOCATIONS = [
    ("São Paulo, SP, Brazil", "hybrid"), ("Rio de Janeiro, RJ, Brazil", "hybrid"),
    ("Belo Horizonte, MG, Brazil", "onsite"), ("Curitiba, PR, Brazil", "hybrid"),
    ("Florianópolis, SC, Brazil", "remote"), ("Porto Alegre, RS, Brazil", "onsite"),
    ("Recife, PE, Brazil", "remote"), ("Remote - Brazil", "remote"),
    ("Remote - LATAM", "remote"), ("Campinas, SP, Brazil", "hybrid"),
]
SOURCES = ["gupy", "greenhouse", "lever", "ashby", "workday", "linkedin"]
SKILLS = [
    "python", "sql", "spark", "kafka", "airflow", "aws glue", "aws emr", "databricks",
    "dbt", "duckdb", "terraform", "docker", "kubernetes", "scala", "pyspark", "athena",
]


def make_job_id(source: str, company: str, title: str, location: str, n: int) -> str:
    """Stable natural key, like the Jobs Index: hash of source + identity fields."""
    raw = f"{source}|{company}|{title}|{location}|{n}".encode()
    return hashlib.sha1(raw).hexdigest()[:16]


def _salary(rng: random.Random) -> str | None:
    if rng.random() < 0.55:
        return None  # most postings in Brazil omit salary
    low = rng.randrange(6, 25) * 1000
    high = low + rng.randrange(2, 9) * 1000
    return f"R$ {low:,} - R$ {high:,} / mês".replace(",", ".")


def generate_jobs(
    n: int = 500,
    seed: int = 42,
    start: datetime = datetime(2026, 10, 1, tzinfo=UTC),
    days: int = 30,
    hot_source: str | None = None,
    hot_share: float = 0.0,
) -> list[dict]:
    """Return ``n`` job postings.  ``hot_source``/``hot_share`` inject source skew."""
    rng = random.Random(seed)
    jobs = []
    for i in range(n):
        source = hot_source if hot_source and rng.random() < hot_share else rng.choice(SOURCES)
        company = rng.choice(COMPANIES)
        title = rng.choice(TITLES)
        location, workplace = rng.choice(LOCATIONS)
        posted = start + timedelta(minutes=rng.randrange(0, days * 24 * 60))
        first_seen = posted + timedelta(minutes=rng.randrange(5, 6 * 60))
        last_seen = first_seen + timedelta(hours=rng.randrange(1, 24 * 21))
        jobs.append(
            {
                "job_id": make_job_id(source, company, title, location, i),
                "company": company,
                "title": title,
                "location": location,
                "workplace": workplace,
                "posted_at": posted.isoformat(),
                "first_seen_at": first_seen.isoformat(),
                "last_seen_at": last_seen.isoformat(),
                "source": source,
                "salary": _salary(rng),
                "skills": sorted(rng.sample(SKILLS, rng.randrange(2, 6))),
            }
        )
    return jobs


def write_jsonl(rows: Iterable[dict], path: str) -> int:
    count = 0
    with open(path, "w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n")
            count += 1
    return count


def read_jsonl(path: str) -> list[dict]:
    with open(path, encoding="utf-8") as fh:
        return [json.loads(line) for line in fh if line.strip()]
