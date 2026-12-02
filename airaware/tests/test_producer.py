import json
from pathlib import Path

from ingestion.producer import StateStore, build_messages

FIXTURE = json.loads((Path(__file__).parent / "fixtures" / "latest_sample.json").read_text(encoding="utf-8"))
STATION = {
    "city": "Delhi", "location_id": 5586,
    "sensors": {12234768: ("pm10", "µg/m³"), 12234766: ("no2", "ppb"),
                12234767: ("o3", "µg/m³"), 12234764: ("co", "ppb")},
}


def test_build_messages_keeps_known_sensors_with_value_and_time():
    msgs = build_messages(STATION, FIXTURE["5586"], already_sent={})
    # unknown sensor 99999999, null value (o3) and missing datetime (co) are dropped
    assert [(m["sensor_id"], m["parameter"]) for m in msgs] == [(12234768, "pm10"), (12234766, "no2")]
    assert msgs[0] == {
        "location_id": 5586, "sensor_id": 12234768, "city": "Delhi", "parameter": "pm10",
        "unit": "µg/m³", "value": 302.67, "measured_at": "2026-12-02T01:15:00Z", "source": "openaq-latest",
    }


def test_build_messages_skips_readings_already_sent():
    sent = {"12234768": "2026-12-02T01:15:00Z", "12234766": "2026-12-02T00:15:00Z"}
    msgs = build_messages(STATION, FIXTURE["5586"], already_sent=sent)
    assert [m["sensor_id"] for m in msgs] == [12234766]


def test_state_store_keeps_newest_and_round_trips(tmp_path):
    path = tmp_path / "state" / "producer_state.json"
    st = StateStore(path)
    assert st.data == {}
    st.update([{"sensor_id": 1, "measured_at": "2026-12-02T01:00:00Z"},
               {"sensor_id": 1, "measured_at": "2026-12-02T00:00:00Z"},
               {"sensor_id": 2, "measured_at": "2026-12-01T23:00:00Z"}])
    assert st.data == {"1": "2026-12-02T01:00:00Z", "2": "2026-12-01T23:00:00Z"}
    st.save()
    assert StateStore(path).data == st.data
    assert not path.with_suffix(".tmp").exists()
