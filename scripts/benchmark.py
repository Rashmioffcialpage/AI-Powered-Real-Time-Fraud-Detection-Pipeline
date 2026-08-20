"""Benchmarks the fraud detection pipeline end to end:

  1. Ingest throughput/latency — how fast transaction-api accepts and
     produces to Kafka (POST /transactions).
  2. Detection latency — the number that actually matters for a real-time
     fraud system: wall-clock time from submitting a transaction to a
     scored decision being available (POST -> Kafka -> fraud-scorer ->
     fraud-decision -> Redis cache), measured via GET .../decision.

Requires the stack running (`docker compose up -d --build`) and a trained
model (`docker compose run --rm fraud-scorer python -m app.train`) — cold
start falls back to the rule-based heuristic, which is faster but skews
the latency numbers.

Usage:
    python scripts/benchmark.py --transactions 500 --concurrency 20
"""

import argparse
import asyncio
import random
import statistics
import sys
import time
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).parent))
from generate_synthetic_transactions import fraud_transaction, legit_transaction, make_users  # noqa: E402


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return float("nan")
    ordered = sorted(values)
    idx = min(int(len(ordered) * pct), len(ordered) - 1)
    return ordered[idx]


async def submit_one(client: httpx.AsyncClient, tx: dict, sem: asyncio.Semaphore) -> tuple[float, str] | None:
    async with sem:
        start = time.perf_counter()
        resp = await client.post("/transactions", json=tx)
        ingest_latency = time.perf_counter() - start
        if resp.status_code != 202:
            print(f"ingest failed: {resp.status_code} {resp.text}")
            return None
        return ingest_latency, resp.json()["transaction_id"]


async def poll_decision(client: httpx.AsyncClient, transaction_id: str, submitted_at: float, timeout: float) -> float | None:
    deadline = submitted_at + timeout
    while time.perf_counter() < deadline:
        resp = await client.get(f"/transactions/{transaction_id}/decision")
        if resp.status_code == 200 and resp.json().get("status") == "scored":
            return time.perf_counter() - submitted_at
        await asyncio.sleep(0.05)
    return None


async def run(args: argparse.Namespace) -> None:
    users = make_users()
    sem = asyncio.Semaphore(args.concurrency)

    async with httpx.AsyncClient(base_url=args.api_url, timeout=10.0) as client:
        transactions = []
        for _ in range(args.transactions):
            user = random.choice(users)
            tx = fraud_transaction(user) if random.random() < 0.1 else legit_transaction(user)
            transactions.append(tx)

        wall_start = time.perf_counter()
        submissions = await asyncio.gather(*(submit_one(client, tx, sem) for tx in transactions))
        wall_elapsed = time.perf_counter() - wall_start

        ok = [s for s in submissions if s is not None]
        ingest_latencies = [s[0] for s in ok]
        submitted_at = time.perf_counter()

        detection_latencies = await asyncio.gather(
            *(poll_decision(client, txid, submitted_at, args.decision_timeout) for _, txid in ok)
        )
        detection_latencies = [d for d in detection_latencies if d is not None]

    print("\n=== Ingest (POST /transactions) ===")
    print(f"  sent:            {len(ok)}/{len(transactions)}")
    print(f"  wall time:       {wall_elapsed:.2f}s")
    print(f"  throughput:      {len(ok) / wall_elapsed:.1f} tx/s")
    print(f"  latency p50/p95/p99 (ms): "
          f"{percentile(ingest_latencies, .50) * 1000:.1f} / "
          f"{percentile(ingest_latencies, .95) * 1000:.1f} / "
          f"{percentile(ingest_latencies, .99) * 1000:.1f}")

    print("\n=== End-to-end detection latency (POST -> scored decision) ===")
    print(f"  scored:          {len(detection_latencies)}/{len(ok)} within {args.decision_timeout}s")
    if detection_latencies:
        print(f"  latency p50/p95/p99 (ms): "
              f"{percentile(detection_latencies, .50) * 1000:.1f} / "
              f"{percentile(detection_latencies, .95) * 1000:.1f} / "
              f"{percentile(detection_latencies, .99) * 1000:.1f}")
        print(f"  mean: {statistics.mean(detection_latencies) * 1000:.1f} ms  "
              f"max: {max(detection_latencies) * 1000:.1f} ms")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--transactions", type=int, default=500)
    parser.add_argument("--concurrency", type=int, default=20)
    parser.add_argument("--api-url", default="http://localhost:8000")
    parser.add_argument("--decision-timeout", type=float, default=15.0, help="max seconds to wait for a decision")
    args = parser.parse_args()
    asyncio.run(run(args))


if __name__ == "__main__":
    main()
