"""Authenticated EMQX connections for the Raspberry Pi scripts."""
import os
import ssl
from pathlib import Path

import paho.mqtt.client as mqtt
from dotenv import load_dotenv

HERE = Path(__file__).resolve().parent
load_dotenv(HERE / ".env", interpolate=False)
HOST = os.getenv("MQTT_HOST", "k49f61ff.aka.us-east-1.emqxsl.com")
TRANSPORT = os.getenv("MQTT_TRANSPORT", "tcp").lower()
PORT = int(os.getenv("MQTT_PORT") or (8084 if TRANSPORT == "websockets" else 8883))


def new_client(client_id=""):
    """Configure the client before any network connection or application callbacks."""
    username = os.getenv("MQTT_USERNAME")
    password = os.getenv("MQTT_PASSWORD")
    if not (username and password):
        raise ValueError("Set MQTT_USERNAME and MQTT_PASSWORD in the environment or Raspberrpi/.env")
    if TRANSPORT not in ("tcp", "websockets"):
        raise ValueError("MQTT_TRANSPORT must be tcp or websockets")
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id, transport=TRANSPORT, protocol=mqtt.MQTTv5)
    if TRANSPORT == "websockets":
        client.ws_set_options(path="/mqtt")
    ca = os.getenv("MQTT_TLS_CAFILE") or str(HERE / "emqxsl-ca.crt")
    client.tls_set_context(ssl.create_default_context(cafile=ca))
    client.username_pw_set(username, password)
    return client
