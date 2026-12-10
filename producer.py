import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path
import requests
from kafka import KafkaProducer
from kafka.errors import KafkaError

KAFKA_BOOTSTRAP_SERVERS = ["localhost:9092"]
KAFKA_TOPIC = "raw_football_events"
STREAM_FILE = Path(__file__).parent / "sample_events_extended.json"
INTERVAL_SECONDS = 30
USE_LIVE_API = False
API_KEY = os.getenv("FOOTBALL_API_KEY", "26316e71d118f820209a1dc80219eb13")


def get_api_url() -> str:
    custom_url = os.getenv("FOOTBALL_API_URL", "").strip()
    if custom_url:
        return custom_url
    today_str = datetime.now().strftime("%Y-%m-%d")
    return f"https://v3.football.api-sports.io/fixtures?date={today_str}"


def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: str(k).encode("utf-8") if k is not None else None,
        acks="all",
        retries=3,
    )


def load_simulated_events(file_path: Path) -> list[dict]:
    if not file_path.exists():
        raise FileNotFoundError(f"File not found: {file_path}")
    with file_path.open("r", encoding="utf-8") as f:
        data = json.load(f)
    if not isinstance(data, list) or not data:
        raise ValueError("Simulation file must contain a non-empty JSON list.")
    return data


def normalize_event(raw_event: dict) -> dict:
    return {
        "match_id": raw_event.get("match_id"),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "league": raw_event.get("league", "Friendly"),
        "home_team": raw_event.get("home_team"),
        "away_team": raw_event.get("away_team"),
        "home_score": raw_event.get("home_score", 0),
        "away_score": raw_event.get("away_score", 0),
        "half": raw_event.get("half"),
        "minute": raw_event.get("minute"),
        "event_type": raw_event.get("event_type"),
        "team_side": raw_event.get("team_side"),
        "player": raw_event.get("player"),
    }


def fetch_events_from_api() -> list[dict]:
    api_url = get_api_url()
    if not api_url or not API_KEY:
        return []
    headers = {"x-apisports-key": API_KEY}
    response = requests.get(api_url, headers=headers, timeout=15)
    response.raise_for_status()
    body = response.json()
    items = body.get("response", [])
    normalized = []
    for item in items:
        fixture = item.get("fixture", {})
        status = fixture.get("status", {})
        elapsed = status.get("elapsed")
        teams = item.get("teams", {})
        goals = item.get("goals", {})
        normalized.append(
            normalize_event(
                {
                    "match_id": fixture.get("id"),
                    "league": item.get("league", {}).get("name", "Football"),
                    "home_team": teams.get("home", {}).get("name"),
                    "away_team": teams.get("away", {}).get("name"),
                    "home_score": goals.get("home", 0) or 0,
                    "away_score": goals.get("away", 0) or 0,
                    "half": 1 if (elapsed is not None and elapsed <= 45) else 2,
                    "minute": elapsed,
                    "event_type": status.get("short", "fixture_update"),
                    "team_side": None,
                    "player": None,
                }
            )
        )
    return normalized


def run_producer(loop_forever: bool = True) -> None:
    simulated_events = load_simulated_events(STREAM_FILE)
    producer = create_producer()
    seen_signatures = set()
    print(f"Sending events to topic '{KAFKA_TOPIC}'...")

    try:
        while True:
            events_to_send = []
            if USE_LIVE_API:
                try:
                    api_events = fetch_events_from_api()
                    for ev in api_events:
                        sig = (
                            ev["match_id"],
                            ev["home_score"],
                            ev["away_score"],
                            ev["minute"],
                            ev["event_type"],
                        )
                        if sig not in seen_signatures:
                            seen_signatures.add(sig)
                            events_to_send.append(ev)
                except requests.RequestException as err:
                    print(f"API request failed, falling back to simulation: {err}")

            if not events_to_send and not USE_LIVE_API:
                events_to_send = [normalize_event(ev) for ev in simulated_events]

            for payload in events_to_send:
                future = producer.send(
                    KAFKA_TOPIC,
                    key=payload["match_id"],
                    value=payload,
                )
                record_metadata = future.get(timeout=10)
                print(
                    f"[SENT] match={payload['match_id']} | "
                    f"{payload['home_team']} {payload['home_score']}-{payload['away_score']} {payload['away_team']} | "
                    f"half={payload['half']} min={payload['minute']}' | "
                    f"event={payload['event_type']} | "
                    f"partition={record_metadata.partition} offset={record_metadata.offset}"
                )

            if not loop_forever:
                break
            time.sleep(INTERVAL_SECONDS)

    except KeyboardInterrupt:
        print("\nProducer stopped by user.")
    except KafkaError as e:
        print(f"Kafka error: {e}")
    finally:
        producer.flush()
        producer.close()
        print("Producer closed cleanly.")


if __name__ == "__main__":
    run_producer(loop_forever=True)
