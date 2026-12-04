import json
from datetime import datetime, timezone
from pathlib import Path

# Store the audit log in the project directory
LOG_FILE = Path(__file__).resolve().parent / "audit_log.jsonl"


def write_log(event_type, data):
    """Save an event with its timestamp."""

    entry = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "event": event_type,
        "data": data
    }

    with LOG_FILE.open("a", encoding="utf-8") as file:
        file.write(json.dumps(entry) + "\n")

    print(f"AUDIT LOG: {event_type} recorded")


def log_order(order):
    """Record a received trading order."""
    write_log("ORDER", order)


def log_trade(trade):
    """Record a completed trade."""
    write_log("TRADE", trade)