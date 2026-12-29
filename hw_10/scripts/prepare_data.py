"""Make small disjoint, reproducible training and evaluation inputs for Kubernetes."""
import argparse
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

COLUMNS = ["tx_amount", "tx_time_seconds", "tx_time_days", "tx_fraud"]


def sample(day):
    directory = Path("data/input_data") / f"{day}.parquet"
    files = sorted(directory.glob("part-*.parquet")) or [directory]
    sizes = [pq.ParquetFile(file).metadata.num_rows for file in files]
    indices = np.sort(np.random.default_rng(42).choice(sum(sizes), 10000, replace=False))
    offset = 0
    parts = []
    for file, count in zip(files, sizes):
        local = indices[(indices >= offset) & (indices < offset + count)] - offset
        if len(local):
            parts.append(pq.read_table(file, columns=COLUMNS).take(local).to_pandas())
        offset += count
    frame = pd.concat(parts)
    if not np.isfinite(frame.values).all() or set(frame.tx_fraud) != {0, 1}:
        raise ValueError(f"Bad features or labels in {day}")
    return frame


def synthetic(first_day):
    rng = np.random.default_rng(42 + first_day)
    seconds = np.sort(rng.integers(first_day * 86400, (first_day + 30) * 86400, 10000))
    amount = np.round(rng.lognormal(4, 0.9, len(seconds)), 2)
    risk = np.where(amount > 300, 0.65, 0.005)
    return pd.DataFrame({
        "tx_amount": amount, "tx_time_seconds": seconds, "tx_time_days": seconds // 86400,
        "tx_fraud": rng.binomial(1, risk),
    })


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--synthetic", action="store_true", help="Generate demo data without Parquet")
    args = parser.parse_args()
    directory = Path("data")
    directory.mkdir(exist_ok=True)
    if args.synthetic:
        if any((directory / name).exists() for name in ("train.csv", "evaluation.csv")):
            parser.error("Demo mode requires both output CSV paths to be unused")
        train, test = synthetic(30), synthetic(60)
    else:
        train, test = sample("2019-09-21"), sample("2019-10-21")
    if train.tx_time_seconds.max() >= test.tx_time_seconds.min():
        raise ValueError("Overlapping train and evaluation periods")
    for name, data in [("train", train), ("evaluation", test)]:
        data.to_csv(directory / f"{name}.csv", index=False, mode="x" if args.synthetic else "w")
        print(name, len(data), int(data.tx_fraud.sum()), data.tx_time_days.min(), data.tx_time_days.max())


if __name__ == "__main__":
    main()
