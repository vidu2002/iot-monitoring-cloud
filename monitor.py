"""
IoT Sensor Alert Monitor — Cloud
=================================
Connects to the shiftr.io MQTT broker and evaluates incoming
sensor readings against configured thresholds in real time.

Telegram : immediate alert dispatched on every threshold breach
Resend   : hourly HTML status report at the top of each UTC hour
           sent only when one or more sensors are in ALERT or NO DATA

Topics subscribed:
  group3/+/dht11       — {"temperature": float, "humidity": float}
  group3/+/temperature — {"temperature": float}
  group3/+/turbidity   — {"NTU_raw": float}
  group3/+/pH          — {"pH": float}
  group3/+/light       — {"lux": float}
"""

import json
import os
import time
import logging
import threading
from datetime import datetime, timezone

import requests
import paho.mqtt.client as mqtt

# ── Logging ───────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)


# ── Configuration ─────────────────────────────────────────────────────────────
def env(key, default=""):
    return os.environ.get(key, default)


# MQTT — shiftr.io broker
MQTT_BROKER   = env("MQTT_BROKER",   "trc4200-2026s1.cloud.shiftr.io")
MQTT_PORT     = int(env("MQTT_PORT", "1883"))
MQTT_USERNAME = env("MQTT_USERNAME", "")
MQTT_PASSWORD = env("MQTT_PASSWORD", "")

MQTT_TOPICS = [
    ("group3/+/dht11",       1),
    ("group3/+/temperature", 1),
    ("group3/+/turbidity",   1),
    ("group3/+/pH",          1),
    ("group3/+/light",       1),
]

# Telegram
TELEGRAM_BOT_TOKEN = env("CLOUD_TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID   = env("CLOUD_TELEGRAM_CHAT_ID",   "")

# Resend email
RESEND_API_KEY   = env("RESEND_API_KEY",   "")
ALERT_EMAIL_FROM = env("ALERT_EMAIL_FROM", "alerts@yourdomain.com")
ALERT_EMAIL_TO   = env("ALERT_EMAIL_TO",   "")

# ── Thresholds ─────────────────────────────────────────────────────────────────
TEMP_HIGH      = float(env("TEMP_HIGH_THRESHOLD",      "35.0"))
TEMP_LOW       = float(env("TEMP_LOW_THRESHOLD",       "15.0"))
HUM_HIGH       = float(env("HUMIDITY_HIGH_THRESHOLD",  "90.0"))
HUM_LOW        = float(env("HUMIDITY_LOW_THRESHOLD",   "30.0"))
TURBIDITY_HIGH = float(env("TURBIDITY_HIGH_THRESHOLD", "500.0"))
PH_LOW         = float(env("PH_LOW_THRESHOLD",         "6.0"))
PH_HIGH        = float(env("PH_HIGH_THRESHOLD",        "9.0"))
LIGHT_LOW      = float(env("LIGHT_LOW_THRESHOLD",      "10.0"))
LIGHT_HIGH     = float(env("LIGHT_HIGH_THRESHOLD",     "100000.0"))

CHECK_INTERVAL = int(env("CHECK_INTERVAL_SECONDS", "60"))
ALERT_COOLDOWN = int(env("ALERT_COOLDOWN_SECONDS", "300"))
STALE_SECONDS  = 300   # readings older than 5 min are treated as NO DATA


# ── Shared state (MQTT thread ↔ main thread) ──────────────────────────────────
_lock               = threading.Lock()
latest_readings:    dict[str, float] = {}   # field  → latest value
reading_timestamps: dict[str, float] = {}   # field  → time.monotonic() of last update

last_alert_time: dict[str, float] = {}
last_email_hour: int = -1   # UTC hour of last sent email (-1 = never)


# ── MQTT callbacks ────────────────────────────────────────────────────────────
def on_connect(client, userdata, flags, rc):
    if rc == 0:
        log.info("MQTT connected to broker")
        for topic, qos in MQTT_TOPICS:
            client.subscribe(topic, qos)
            log.info(f"  Subscribed: {topic}")
    else:
        log.error(f"MQTT connection failed — rc={rc}")


def on_message(client, userdata, msg):
    """Called by paho background thread on every arriving message."""
    try:
        payload = json.loads(msg.payload.decode())
        now = time.monotonic()
        with _lock:
            for field, value in payload.items():
                if isinstance(value, (int, float)):
                    latest_readings[field]    = float(value)
                    reading_timestamps[field] = now
        log.debug(f"MQTT [{msg.topic}]: {payload}")
    except Exception as exc:
        log.warning(f"Bad MQTT payload on {msg.topic}: {exc}")


def on_disconnect(client, userdata, rc):
    if rc != 0:
        log.warning(f"MQTT disconnected unexpectedly (rc={rc}) — will auto-reconnect")


def start_mqtt_client() -> mqtt.Client:
    """Create, configure, and start the paho MQTT client (background loop)."""
    client = mqtt.Client(client_id="alert-monitor-cloud", clean_session=True)
    client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)
    client.on_connect    = on_connect
    client.on_message    = on_message
    client.on_disconnect = on_disconnect
    client.reconnect_delay_set(min_delay=5, max_delay=60)
    client.connect_async(MQTT_BROKER, MQTT_PORT, keepalive=60)
    client.loop_start()   # spawns a background thread
    return client


# ── Helpers ───────────────────────────────────────────────────────────────────
def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def ts() -> str:
    return utc_now().strftime("%Y-%m-%d %H:%M:%S UTC")


def fmt(value, decimals=1):
    return f"{value:.{decimals}f}" if value is not None else "—"


def sensor_status(value, low, high):
    """Return (status_label, is_alert)."""
    if value is None:
        return "NO DATA", True
    if value < low or value > high:
        return "ALERT", True
    return "OK", False


def get_fresh_readings() -> dict:
    """
    Return a snapshot of latest_readings, excluding any field whose last
    update is older than STALE_SECONDS (those are treated as NO DATA).
    """
    now = time.monotonic()
    result = {}
    with _lock:
        for field, value in latest_readings.items():
            age = now - reading_timestamps.get(field, 0)
            if age <= STALE_SECONDS:
                result[field] = value
    return result


# ── Telegram — real-time alerts ───────────────────────────────────────────────
def send_telegram(message: str) -> bool:
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        log.warning("Telegram not configured (CLOUD_TELEGRAM_BOT_TOKEN / CLOUD_TELEGRAM_CHAT_ID missing)")
        return False
    try:
        resp = requests.post(
            f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage",
            json={"chat_id": TELEGRAM_CHAT_ID, "text": message, "parse_mode": "HTML"},
            timeout=10,
        )
        ok = resp.status_code == 200
        if not ok:
            log.warning(f"Telegram HTTP {resp.status_code}: {resp.text[:200]}")
        return ok
    except Exception as exc:
        log.error(f"Telegram send failed: {exc}")
        return False


def fire_alert(alert_key: str, message: str):
    """Fire an immediate Telegram alert, respecting the cooldown window."""
    now = time.monotonic()
    if now - last_alert_time.get(alert_key, 0) < ALERT_COOLDOWN:
        return
    last_alert_time[alert_key] = now
    log.warning(f"ALERT [{alert_key}]: {message.splitlines()[0]}")
    send_telegram(f"<b>[IoT Alert] {alert_key}</b>\n\n{message}")


# ── HTML email builder ────────────────────────────────────────────────────────
def build_html_email(readings: dict, alert_sensors: list, report_time: str) -> str:
    """Build a rich HTML email showing sensor status table + threshold table."""

    temp = readings.get("temperature")
    hum  = readings.get("humidity")
    ntu  = readings.get("NTU_raw")
    ph   = readings.get("pH")
    lux  = readings.get("lux")

    sensors = [
        ("🌡️ Temperature", temp, f"{fmt(temp)} °C",  TEMP_LOW,      TEMP_HIGH,      f"{TEMP_LOW} – {TEMP_HIGH} °C"),
        ("💧 Humidity",     hum,  f"{fmt(hum)} %",    HUM_LOW,       HUM_HIGH,       f"{HUM_LOW} – {HUM_HIGH} %"),
        ("🌊 Turbidity",    ntu,  f"{fmt(ntu)} NTU",  0,             TURBIDITY_HIGH, f"< {TURBIDITY_HIGH:.0f} NTU"),
        ("⚗️ pH",           ph,   f"{fmt(ph, 2)}",    PH_LOW,        PH_HIGH,        f"{PH_LOW} – {PH_HIGH}"),
        ("☀️ Light",        lux,  f"{fmt(lux)} lux",  LIGHT_LOW,     LIGHT_HIGH,     f"{LIGHT_LOW:.0f} – {LIGHT_HIGH:.0f} lux"),
    ]

    alert_count  = len(alert_sensors)
    header_color = "#c0392b" if alert_count > 0 else "#27ae60"
    header_text  = (
        f"⚠️ {alert_count} Sensor Alert{'s' if alert_count != 1 else ''} Detected"
        if alert_count > 0 else "✅ All Sensors Normal"
    )

    # ── Sensor rows ──
    sensor_rows = ""
    for label, value, reading, low, high, threshold in sensors:
        status, is_alert = sensor_status(value, low, high)
        if is_alert and value is None:
            row_bg, status_bg, status_col, reading_col = "#fff3f3", "#e74c3c", "#ffffff", "#999999"
        elif is_alert:
            row_bg, status_bg, status_col, reading_col = "#fff3f3", "#e74c3c", "#ffffff", "#c0392b"
        else:
            row_bg, status_bg, status_col, reading_col = "#f9fff9", "#27ae60", "#ffffff", "#2c3e50"

        sensor_rows += f"""
        <tr style="background:{row_bg};">
          <td style="padding:10px 14px;font-weight:600;color:#2c3e50;border-bottom:1px solid #ecf0f1;">{label}</td>
          <td style="padding:10px 14px;font-size:15px;font-weight:700;color:{reading_col};border-bottom:1px solid #ecf0f1;">{reading}</td>
          <td style="padding:10px 14px;color:#7f8c8d;border-bottom:1px solid #ecf0f1;">{threshold}</td>
          <td style="padding:10px 14px;border-bottom:1px solid #ecf0f1;">
            <span style="background:{status_bg};color:{status_col};padding:3px 10px;border-radius:12px;font-size:12px;font-weight:700;letter-spacing:0.5px;">{status}</span>
          </td>
        </tr>"""

    # ── Alert bullets ──
    alert_bullets = ""
    if alert_sensors:
        items = "".join(f"<li style='margin:4px 0;'>{s}</li>" for s in alert_sensors)
        alert_bullets = f"""
        <div style="background:#fdf3f3;border-left:4px solid #e74c3c;border-radius:0 6px 6px 0;padding:12px 16px;margin:20px 0;">
          <strong style="color:#c0392b;">Active Alerts:</strong>
          <ul style="margin:8px 0 0 0;padding-left:20px;color:#2c3e50;">{items}</ul>
        </div>"""

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width,initial-scale=1.0">
  <title>IoT Sensor Hourly Report</title>
</head>
<body style="margin:0;padding:0;background:#f0f2f5;font-family:'Segoe UI',Arial,sans-serif;">
  <table width="100%" cellpadding="0" cellspacing="0" style="background:#f0f2f5;padding:30px 0;">
    <tr><td align="center">
      <table width="600" cellpadding="0" cellspacing="0" style="max-width:600px;background:#ffffff;border-radius:12px;overflow:hidden;box-shadow:0 4px 20px rgba(0,0,0,0.10);">

        <!-- Header -->
        <tr>
          <td style="background:{header_color};padding:28px 30px;text-align:center;">
            <div style="font-size:13px;color:rgba(255,255,255,0.8);letter-spacing:1px;text-transform:uppercase;margin-bottom:6px;">
              TRC4200 IoT Monitoring · Hourly Report
            </div>
            <div style="font-size:22px;font-weight:700;color:#ffffff;">{header_text}</div>
            <div style="font-size:13px;color:rgba(255,255,255,0.85);margin-top:6px;">{report_time}</div>
          </td>
        </tr>

        <!-- Alert summary -->
        <tr><td style="padding:0 30px;">{alert_bullets}</td></tr>

        <!-- Sensor status table -->
        <tr><td style="padding:20px 30px 10px;">
          <div style="font-size:14px;font-weight:700;color:#7f8c8d;letter-spacing:0.8px;text-transform:uppercase;margin-bottom:12px;">Sensor Status</div>
          <table width="100%" cellpadding="0" cellspacing="0" style="border-radius:8px;overflow:hidden;border:1px solid #ecf0f1;">
            <thead>
              <tr style="background:#2c3e50;">
                <th style="padding:10px 14px;text-align:left;color:#bdc3c7;font-size:12px;font-weight:600;letter-spacing:0.5px;text-transform:uppercase;">Sensor</th>
                <th style="padding:10px 14px;text-align:left;color:#bdc3c7;font-size:12px;font-weight:600;letter-spacing:0.5px;text-transform:uppercase;">Reading</th>
                <th style="padding:10px 14px;text-align:left;color:#bdc3c7;font-size:12px;font-weight:600;letter-spacing:0.5px;text-transform:uppercase;">Safe Range</th>
                <th style="padding:10px 14px;text-align:left;color:#bdc3c7;font-size:12px;font-weight:600;letter-spacing:0.5px;text-transform:uppercase;">Status</th>
              </tr>
            </thead>
            <tbody>{sensor_rows}
            </tbody>
          </table>
        </td></tr>

        <!-- Threshold reference -->
        <tr><td style="padding:20px 30px 10px;">
          <div style="font-size:14px;font-weight:700;color:#7f8c8d;letter-spacing:0.8px;text-transform:uppercase;margin-bottom:12px;">Configured Thresholds</div>
          <table width="100%" cellpadding="0" cellspacing="0" style="border-radius:8px;overflow:hidden;border:1px solid #ecf0f1;">
            <thead>
              <tr style="background:#34495e;">
                <th style="padding:9px 14px;text-align:left;color:#bdc3c7;font-size:12px;font-weight:600;letter-spacing:0.5px;text-transform:uppercase;">Parameter</th>
                <th style="padding:9px 14px;text-align:left;color:#bdc3c7;font-size:12px;font-weight:600;letter-spacing:0.5px;text-transform:uppercase;">Min</th>
                <th style="padding:9px 14px;text-align:left;color:#bdc3c7;font-size:12px;font-weight:600;letter-spacing:0.5px;text-transform:uppercase;">Max</th>
                <th style="padding:9px 14px;text-align:left;color:#bdc3c7;font-size:12px;font-weight:600;letter-spacing:0.5px;text-transform:uppercase;">Unit</th>
              </tr>
            </thead>
            <tbody>
              <tr style="background:#ffffff;"><td style="padding:9px 14px;border-bottom:1px solid #ecf0f1;color:#2c3e50;">🌡️ Temperature</td><td style="padding:9px 14px;border-bottom:1px solid #ecf0f1;color:#2980b9;">{TEMP_LOW}</td><td style="padding:9px 14px;border-bottom:1px solid #ecf0f1;color:#e74c3c;">{TEMP_HIGH}</td><td style="padding:9px 14px;border-bottom:1px solid #ecf0f1;color:#7f8c8d;">°C</td></tr>
              <tr style="background:#f8f9fa;"><td style="padding:9px 14px;border-bottom:1px solid #ecf0f1;color:#2c3e50;">💧 Humidity</td><td style="padding:9px 14px;border-bottom:1px solid #ecf0f1;color:#2980b9;">{HUM_LOW}</td><td style="padding:9px 14px;border-bottom:1px solid #ecf0f1;color:#e74c3c;">{HUM_HIGH}</td><td style="padding:9px 14px;border-bottom:1px solid #ecf0f1;color:#7f8c8d;">%</td></tr>
              <tr style="background:#ffffff;"><td style="padding:9px 14px;border-bottom:1px solid #ecf0f1;color:#2c3e50;">🌊 Turbidity</td><td style="padding:9px 14px;border-bottom:1px solid #ecf0f1;color:#2980b9;">0</td><td style="padding:9px 14px;border-bottom:1px solid #ecf0f1;color:#e74c3c;">{TURBIDITY_HIGH:.0f}</td><td style="padding:9px 14px;border-bottom:1px solid #ecf0f1;color:#7f8c8d;">NTU</td></tr>
              <tr style="background:#f8f9fa;"><td style="padding:9px 14px;border-bottom:1px solid #ecf0f1;color:#2c3e50;">⚗️ pH</td><td style="padding:9px 14px;border-bottom:1px solid #ecf0f1;color:#2980b9;">{PH_LOW}</td><td style="padding:9px 14px;border-bottom:1px solid #ecf0f1;color:#e74c3c;">{PH_HIGH}</td><td style="padding:9px 14px;border-bottom:1px solid #ecf0f1;color:#7f8c8d;">pH</td></tr>
              <tr style="background:#ffffff;"><td style="padding:9px 14px;color:#2c3e50;">☀️ Light</td><td style="padding:9px 14px;color:#2980b9;">{LIGHT_LOW:.0f}</td><td style="padding:9px 14px;color:#e74c3c;">{LIGHT_HIGH:.0f}</td><td style="padding:9px 14px;color:#7f8c8d;">lux</td></tr>
            </tbody>
          </table>
        </td></tr>

        <!-- Footer -->
        <tr>
          <td style="padding:20px 30px 28px;text-align:center;border-top:1px solid #ecf0f1;margin-top:10px;">
            <div style="font-size:12px;color:#95a5a6;line-height:1.6;">
              IoT Monitoring System · TRC4200 Cyber Physical Systems<br>
              MQTT Broker: {MQTT_BROKER}
              This report is sent at the top of every UTC hour when alerts are active.
            </div>
          </td>
        </tr>

      </table>
    </td></tr>
  </table>
</body>
</html>"""


# ── Resend — hourly alert email ───────────────────────────────────────────────
def send_hourly_email(readings: dict, alert_sensors: list):
    """Send HTML email via Resend. Only called when alerts are active."""
    if not RESEND_API_KEY or not ALERT_EMAIL_TO:
        log.warning("Resend not configured — check RESEND_API_KEY / ALERT_EMAIL_TO")
        return

    report_time = ts()
    alert_count = len(alert_sensors)
    subject = (
        f"[IoT Alert] {alert_count} Sensor Issue{'s' if alert_count != 1 else ''} — {report_time}"
        if alert_count > 0
        else f"[IoT Report] All Sensors Normal — {report_time}"
    )

    try:
        resp = requests.post(
            "https://api.resend.com/emails",
            headers={"Authorization": f"Bearer {RESEND_API_KEY}"},
            json={
                "from":    ALERT_EMAIL_FROM,
                "to":      [ALERT_EMAIL_TO],
                "subject": subject,
                "html":    build_html_email(readings, alert_sensors, report_time),
            },
            timeout=15,
        )
        if resp.status_code in (200, 201):
            log.info(f"Hourly email sent → {ALERT_EMAIL_TO} ({len(alert_sensors)} issue(s))")
        else:
            log.warning(f"Resend HTTP {resp.status_code}: {resp.text[:300]}")
    except Exception as exc:
        log.error(f"Resend send failed: {exc}")


# ── Threshold checks → Telegram real-time ────────────────────────────────────
def check_thresholds(r: dict):
    temp = r.get("temperature")
    if temp is not None:
        if temp > TEMP_HIGH:
            fire_alert("HIGH_TEMP",
                f"Temperature too HIGH\nReading : {temp:.1f} °C\nLimit   : {TEMP_HIGH} °C\nTime    : {ts()}\n\n"
                f"⚠️ Heat stress risk for crops/livestock.")
        elif temp < TEMP_LOW:
            fire_alert("LOW_TEMP",
                f"Temperature too LOW\nReading : {temp:.1f} °C\nLimit   : {TEMP_LOW} °C\nTime    : {ts()}\n\n"
                f"⚠️ Cold stress may affect plant growth.")

    hum = r.get("humidity")
    if hum is not None:
        if hum > HUM_HIGH:
            fire_alert("HIGH_HUMIDITY",
                f"Humidity too HIGH\nReading : {hum:.1f} %\nLimit   : {HUM_HIGH} %\nTime    : {ts()}\n\n"
                f"⚠️ Risk of fungal disease in high humidity.")
        elif hum < HUM_LOW:
            fire_alert("LOW_HUMIDITY",
                f"Humidity too LOW\nReading : {hum:.1f} %\nLimit   : {HUM_LOW} %\nTime    : {ts()}\n\n"
                f"⚠️ Plants may experience drought stress.")

    ntu = r.get("NTU_raw")
    if ntu is not None and ntu > TURBIDITY_HIGH:
        fire_alert("HIGH_TURBIDITY",
            f"Water Turbidity too HIGH\nReading : {ntu:.1f} NTU\nLimit   : {TURBIDITY_HIGH:.0f} NTU\nTime    : {ts()}\n\n"
            f"⚠️ Water may be contaminated or sediment-heavy.")

    ph = r.get("pH")
    if ph is not None:
        if ph < PH_LOW:
            fire_alert("LOW_PH",
                f"pH too LOW (Acidic)\nReading : {ph:.2f}\nSafe    : {PH_LOW} – {PH_HIGH}\nTime    : {ts()}\n\n"
                f"⚠️ Acidic water can harm crops.")
        elif ph > PH_HIGH:
            fire_alert("HIGH_PH",
                f"pH too HIGH (Alkaline)\nReading : {ph:.2f}\nSafe    : {PH_LOW} – {PH_HIGH}\nTime    : {ts()}\n\n"
                f"⚠️ Alkaline water may reduce nutrient uptake.")

    lux = r.get("lux")
    if lux is not None:
        if lux < LIGHT_LOW:
            fire_alert("LOW_LIGHT",
                f"Light Level too LOW\nReading : {lux:.1f} lux\nLimit   : {LIGHT_LOW} lux\nTime    : {ts()}\n\n"
                f"⚠️ Insufficient light for photosynthesis.")
        elif lux > LIGHT_HIGH:
            fire_alert("HIGH_LIGHT",
                f"Light Level too HIGH\nReading : {lux:.1f} lux\nLimit   : {LIGHT_HIGH:.0f} lux\nTime    : {ts()}\n\n"
                f"⚠️ Extreme light may cause photo-inhibition.")


def get_alert_sensors(readings: dict) -> list[str]:
    """Return list of sensor names currently in alert or no-data state."""
    alerts = []
    checks = [
        ("Temperature", readings.get("temperature"), TEMP_LOW,  TEMP_HIGH),
        ("Humidity",    readings.get("humidity"),    HUM_LOW,   HUM_HIGH),
        ("Turbidity",   readings.get("NTU_raw"),     0,         TURBIDITY_HIGH),
        ("pH",          readings.get("pH"),          PH_LOW,    PH_HIGH),
        ("Light",       readings.get("lux"),         LIGHT_LOW, LIGHT_HIGH),
    ]
    for name, val, lo, hi in checks:
        if val is None:
            alerts.append(f"{name}: No data")
        elif val < lo or val > hi:
            alerts.append(f"{name}: {val:.2f} (range {lo}–{hi})")
    return alerts


# ── Main loop ─────────────────────────────────────────────────────────────────
def main():
    global last_email_hour

    log.info("=" * 60)
    log.info("IoT Cloud Alert Monitor starting  [MQTT-direct mode]")
    log.info(f"  MQTT     : {MQTT_BROKER}:{MQTT_PORT}  user={MQTT_USERNAME}")
    log.info(f"  Telegram : real-time alerts → chat {TELEGRAM_CHAT_ID}")
    log.info(f"  Email    : hourly at UTC xx:00, only when alerts active → {ALERT_EMAIL_TO}")
    log.info(f"  Temp     : [{TEMP_LOW}, {TEMP_HIGH}] °C")
    log.info(f"  Humidity : [{HUM_LOW}, {HUM_HIGH}] %")
    log.info(f"  NTU      : < {TURBIDITY_HIGH}")
    log.info(f"  pH       : [{PH_LOW}, {PH_HIGH}]")
    log.info(f"  Lux      : [{LIGHT_LOW}, {LIGHT_HIGH}]")
    log.info(f"  Stale    : data older than {STALE_SECONDS}s treated as NO DATA")
    log.info("=" * 60)

    # Start MQTT background thread
    mqtt_client = start_mqtt_client()

    # Give broker time to connect and deliver first messages
    log.info("Waiting 10 s for MQTT connection and initial data…")
    time.sleep(10)

    while True:
        try:
            readings = get_fresh_readings()

            if not readings:
                log.warning("No fresh sensor data — MQTT not delivering or all readings stale")
                fire_alert("NO_DATA",
                    f"No Sensor Data\n"
                    f"No readings received in the past {STALE_SECONDS // 60} minutes.\n"
                    f"Time: {ts()}\n\n"
                    f"⚠️ Check shiftr.io broker and device connectivity.")
            else:
                log.info(
                    f"temp={readings.get('temperature', '—')}°C  "
                    f"hum={readings.get('humidity', '—')}%  "
                    f"NTU={readings.get('NTU_raw', '—')}  "
                    f"pH={readings.get('pH', '—')}  "
                    f"lux={readings.get('lux', '—')}"
                )
                check_thresholds(readings)

            # ── Hourly email at top of UTC hour ──────────────────────────────
            now_utc  = utc_now()
            cur_hour = now_utc.hour

            if now_utc.minute == 0 and cur_hour != last_email_hour:
                alert_sensors = get_alert_sensors(readings) if readings else ["ALL: No sensor data"]
                if alert_sensors:
                    log.info(f"UTC {cur_hour:02d}:00 — sending alert email ({len(alert_sensors)} issue(s))")
                    send_hourly_email(readings, alert_sensors)
                else:
                    log.info(f"UTC {cur_hour:02d}:00 — all sensors OK, skipping email")
                last_email_hour = cur_hour

        except Exception as exc:
            log.error(f"Unhandled error: {exc}", exc_info=True)

        time.sleep(CHECK_INTERVAL)


if __name__ == "__main__":
    main()
