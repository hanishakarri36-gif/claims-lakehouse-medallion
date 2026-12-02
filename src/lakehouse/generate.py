"""Synthetic healthcare claims and member data generator.

All data produced here is fake. Names, IDs and amounts are randomly generated
and do not represent any real person, payer or provider.
"""
from __future__ import annotations

import argparse
import csv
import json
import random
from datetime import date, timedelta
from pathlib import Path

FIRST = ["Ava", "Liam", "Maya", "Noah", "Zoe", "Eli", "Iris", "Owen", "Leah", "Ravi"]
LAST = ["Shore", "Banks", "Rivera", "Patel", "Nguyen", "Okafor", "Lind", "Moreau"]
PLANS = ["HMO-GOLD", "HMO-SILVER", "PPO-GOLD", "PPO-BRONZE"]
CLAIM_TYPES = ["PROFESSIONAL", "INSTITUTIONAL", "PHARMACY"]
STATUSES = ["PAID", "DENIED", "PENDING"]


def make_members(n: int, rng: random.Random) -> list[dict]:
    members = []
    for i in range(1, n + 1):
        dob = date(1950, 1, 1) + timedelta(days=rng.randint(0, 25_000))
        members.append(
            {
                "member_id": f"M{i:06d}",
                "first_name": rng.choice(FIRST),
                "last_name": rng.choice(LAST),
                "date_of_birth": dob.isoformat(),
                "ssn": f"9{rng.randint(10, 99)}-{rng.randint(10, 99)}-{rng.randint(1000, 9999)}",
                "plan_code": rng.choice(PLANS),
                "state": rng.choice(["CA", "WA", "OR", "CO", "GA", "VA"]),
            }
        )
    return members


def make_claims(members: list[dict], n: int, rng: random.Random, bad_ratio: float) -> list[dict]:
    claims = []
    start = date(2026, 1, 1)
    for i in range(1, n + 1):
        m = rng.choice(members)
        svc = start + timedelta(days=rng.randint(0, 300))
        billed = round(rng.uniform(40, 9000), 2)
        row = {
            "claim_id": f"C{i:08d}",
            "member_id": m["member_id"],
            "claim_type": rng.choice(CLAIM_TYPES),
            "service_date": svc.isoformat(),
            "billed_amount": billed,
            "paid_amount": round(billed * rng.uniform(0.2, 0.95), 2),
            "status": rng.choice(STATUSES),
            "updated_at": f"{svc.isoformat()}T{rng.randint(0, 23):02d}:00:00",
        }
        if rng.random() < bad_ratio:  # inject realistic defects for the quality layer
            defect = rng.choice(["neg", "null_member", "bad_status", "dupe"])
            if defect == "neg":
                row["paid_amount"] = -abs(row["paid_amount"])
            elif defect == "null_member":
                row["member_id"] = ""
            elif defect == "bad_status":
                row["status"] = "UNKNOWN"
            else:
                claims.append(dict(row))  # exact duplicate delivery
        claims.append(row)
    return claims


def write(out_dir: Path, members: list[dict], claims: list[dict]) -> None:
    (out_dir / "members").mkdir(parents=True, exist_ok=True)
    (out_dir / "claims").mkdir(parents=True, exist_ok=True)
    with open(out_dir / "members" / "members.jsonl", "w") as fh:
        for m in members:
            fh.write(json.dumps(m) + "\n")
    with open(out_dir / "claims" / "claims.csv", "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(claims[0].keys()))
        w.writeheader()
        w.writerows(claims)


def main() -> None:
    p = argparse.ArgumentParser(description="Generate synthetic claims data")
    p.add_argument("--out", default="data/landing")
    p.add_argument("--members", type=int, default=500)
    p.add_argument("--claims", type=int, default=5000)
    p.add_argument("--bad-ratio", type=float, default=0.03)
    p.add_argument("--seed", type=int, default=42)
    a = p.parse_args()
    rng = random.Random(a.seed)
    members = make_members(a.members, rng)
    write(Path(a.out), members, make_claims(members, a.claims, rng, a.bad_ratio))
    print(f"wrote {a.members} members and ~{a.claims} claims to {a.out}")


if __name__ == "__main__":
    main()
