"""Generate nested JSONL application event logs with an injected error spike anomaly."""

from __future__ import annotations

import json
from pathlib import Path
import numpy as np
import pandas as pd

SEED = 42
RAW_LOG_PATH = Path(__file__).resolve().parents[1] / "data" / "raw" / "app_logs.jsonl"

EVENT_TYPES = ["app_open", "view_item", "add_to_cart", "checkout_start", "payment_submit", "search"]
EVENT_PROBS = [0.22, 0.30, 0.16, 0.12, 0.08, 0.12]
PLATFORMS = ["ios", "android", "web"]
PLATFORM_PROBS = [0.40, 0.42, 0.18]


def generate_nested_logs(output_path: Path = RAW_LOG_PATH, n_sessions: int = 9000, seed: int = SEED) -> dict:
    rng = np.random.default_rng(seed)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    days = pd.date_range("2025-11-01", "2025-11-30", freq="D")
    session_days = rng.choice(days, size=n_sessions)

    total_events = 0
    total_errors = 0

    with output_path.open("w", encoding="utf-8") as fh:
        for idx, day_ts in enumerate(session_days, start=1):
            day_str = pd.Timestamp(day_ts).strftime("%Y-%m-%d")
            platform = str(rng.choice(PLATFORMS, p=PLATFORM_PROBS))
            # v2.4.0 rollout on android starting 2025-11-18 causes an error spike until hotfix v2.4.1 on 2025-11-20
            if day_str >= "2025-11-20":
                app_version = "2.4.1" if platform == "android" else "2.3.5"
            elif day_str in ("2025-11-18", "2025-11-19") and platform == "android":
                app_version = "2.4.0" if rng.random() < 0.72 else "2.3.5"
            else:
                app_version = "2.3.5"

            user_id = f"U{int(rng.integers(1, 2200)):05d}"
            n_ev = int(rng.integers(2, 6))
            base_sec = int(rng.integers(0, 82000))
            events = []

            for e_i in range(n_ev):
                ev_type = str(rng.choice(EVENT_TYPES, p=EVENT_PROBS))
                ev_ts = (
                    pd.Timestamp(day_ts) + pd.Timedelta(seconds=base_sec + e_i * int(rng.integers(5, 90)))
                ).strftime("%Y-%m-%dT%H:%M:%SZ")

                # Normal error rate ~1.8%; anomalous spike on android v2.4.0 on Nov 18-19
                is_buggy_release = app_version == "2.4.0" and platform == "android"
                if is_buggy_release and ev_type in ("checkout_start", "payment_submit"):
                    err_prob = 0.42 if day_str == "2025-11-18" else 0.18
                elif is_buggy_release:
                    err_prob = 0.08 if day_str == "2025-11-18" else 0.04
                else:
                    err_prob = 0.018

                is_err = rng.random() < err_prob
                if is_err:
                    total_errors += 1
                    if is_buggy_release and ev_type in ("checkout_start", "payment_submit"):
                        code, msg = "PAYMENT_TIMEOUT_504", "Gateway timeout on checkout API v2.4.0"
                        latency = int(rng.integers(2800, 6200))
                    else:
                        code = str(rng.choice(["NET_408", "AUTH_401", "SRV_500"], p=[0.5, 0.25, 0.25]))
                        msg = f"Transient failure ({code})"
                        latency = int(rng.integers(400, 1800))
                    error_obj = {"code": code, "message": msg}
                    status = "error"
                else:
                    error_obj = None
                    status = "ok"
                    latency = int(rng.integers(45, 420))

                events.append(
                    {
                        "event_id": f"EV{idx:05d}_{e_i}",
                        "event_type": ev_type,
                        "timestamp": ev_ts,
                        "latency_ms": latency,
                        "status": status,
                        "error": error_obj,
                    }
                )
                total_events += 1

            record = {
                "session_id": f"S{idx:06d}",
                "user_id": user_id,
                "device": {
                    "platform": platform,
                    "app_version": app_version,
                },
                "events": events,
            }
            fh.write(json.dumps(record, ensure_ascii=False) + "\n")

    return {"sessions": n_sessions, "events": total_events, "errors": total_errors}


if __name__ == "__main__":
    stats = generate_nested_logs()
    print("Generated nested JSON logs:", stats)
