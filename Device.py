import os
import json
import time
import uuid
import argparse
import threading
import paho.mqtt.client as mqtt

BROKER = os.getenv("MQTT_BROKER", "localhost")
BROKER_PORT = int(os.getenv("MQTT_PORT", "1883"))

parser = argparse.ArgumentParser()
parser.add_argument("--id", required=True, help="internal device id (e.g. Device1)")
parser.add_argument("--display", required=True, help="display name (e.g. Living Room Light)")
parser.add_argument("--delay", type=float, default=1.0)
args = parser.parse_args()

DEVICE_ID = args.id
DISPLAY_NAME = args.display
EXEC_DELAY = args.delay

CMD_TOPIC = f"home/device/{DEVICE_ID}/cmd"
STATE_TOPIC = f"home/device/{DEVICE_ID}/state"
ACK_TOPIC = "home/hub/ack"
DISCOVER_TOPIC = "home/discover"
DISCOVER_RESPONSE = "home/discover/response"

state = {"power": "off", "brightness": 0, "last_action": None}

client = mqtt.Client(client_id=f"device-{DEVICE_ID}")

def on_connect(cl, userdata, flags, rc):
    print(f"Device {DEVICE_ID} ({DISPLAY_NAME}): Connected (rc={rc}). Subscribed to CMD + DISCOVER.")
    cl.subscribe([(CMD_TOPIC, 0), (DISCOVER_TOPIC, 0)])

def publish_discover_response():
    payload = {"device_id": DEVICE_ID, "display_name": DISPLAY_NAME, "capabilities": ["switch","brightness"], "timestamp": time.time()}
    client.publish(DISCOVER_RESPONSE, json.dumps(payload))

def publish_ack(tx):
    ack = {"tx": tx, "device_id": DEVICE_ID, "status": "received", "timestamp": time.time()}
    client.publish(ACK_TOPIC, json.dumps(ack))
    print(f"Device {DEVICE_ID} ({DISPLAY_NAME}): ACK sent tx={tx}")

def publish_state(tx):
    payload = {"tx": tx, "device_id": DEVICE_ID, "state": state.copy(), "timestamp": time.time()}
    client.publish(STATE_TOPIC, json.dumps(payload))
    print(f"Device {DEVICE_ID} ({DISPLAY_NAME}): State published tx={tx}")

def execute_action(tx, action, params):
    publish_ack(tx)
    print(f"Device {DEVICE_ID} ({DISPLAY_NAME}): Executing action='{action}' params={params}")
    time.sleep(EXEC_DELAY)
    if action in ("turn_on", "on"):
        state["power"] = "on"
        state["brightness"] = params.get("brightness", 100)
    elif action in ("turn_off", "off"):
        state["power"] = "off"
        state["brightness"] = params.get("brightness", state.get("brightness", 0))
    elif action == "set_brightness":
        state["brightness"] = params.get("brightness", state.get("brightness", 0))
        state["power"] = "on" if state["brightness"] > 0 else "off"
    state["last_action"] = {"action": action, "params": params, "timestamp": time.time()}
    publish_state(tx)

def on_message(cl, userdata, msg):
    try:
        data = json.loads(msg.payload.decode("utf-8"))
    except Exception:
        return
    if msg.topic == DISCOVER_TOPIC:
        publish_discover_response()
        print(f"Device {DEVICE_ID} ({DISPLAY_NAME}): Discovery response sent.")
        return
    if msg.topic == CMD_TOPIC:
        tx = data.get("tx", str(uuid.uuid4()))
        action = data.get("action")
        params = data.get("params", {}) or {}
        print(f"Device {DEVICE_ID} ({DISPLAY_NAME}): Command received tx={tx} action={action}")
        threading.Thread(target=execute_action, args=(tx, action, params), daemon=True).start()

client.on_connect = on_connect
client.on_message = on_message

def main():
    print(f"Device {DEVICE_ID} ({DISPLAY_NAME}): Starting. Connecting to broker {BROKER}:{BROKER_PORT}")
    client.connect(BROKER, BROKER_PORT, keepalive=60)
    client.loop_forever()

if __name__ == "__main__":
    main()
