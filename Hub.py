# Hub.py
import os
import json
import time
import uuid
import threading
import warnings
import paho.mqtt.client as mqtt

# optional speech support
try:
    import speech_recognition as sr
except Exception:
    sr = None
try:
    import pyaudio
    HAVE_PYAUDIO = True
except Exception:
    HAVE_PYAUDIO = False

try:
    import pyttsx3
    engine = pyttsx3.init()
except Exception:
    engine = None

warnings.filterwarnings("ignore", message="Callback API version 1 is deprecated")

BROKER = os.getenv("MQTT_BROKER", "localhost")
BROKER_PORT = int(os.getenv("MQTT_PORT", "1883"))

DISCOVER_TOPIC = "home/discover"
DISCOVER_RESPONSE = "home/discover/response"
ACK_TOPIC = "home/hub/ack"
STATE_TOPIC_WC = "home/device/+/state"

client = mqtt.Client(client_id="hub")
mic = None
recognizer = sr.Recognizer() if sr else None

# live registry of discovered devices
discovered = {}

# handshake state maps
pending_acks = {}
ack_payloads = {}
pending_states = {}
state_payloads = {}
lock = threading.Lock()

def speak(text):
    if engine:
        engine.say(text)
        engine.runAndWait()
    else:
        # fallback: print so user still sees confirmation
        print("[TTS]", text)

def on_connect(cl, userdata, flags, rc):
    cl.subscribe([(DISCOVER_RESPONSE, 0), (ACK_TOPIC, 0), (STATE_TOPIC_WC, 0)])

def on_message(cl, userdata, msg):
    try:
        data = json.loads(msg.payload.decode("utf-8"))
    except Exception:
        return
    if msg.topic == DISCOVER_RESPONSE:
        did = data.get("device_id")
        display = data.get("display_name", did)
        if did:
            discovered[did] = display
    elif msg.topic == ACK_TOPIC:
        tx = data.get("tx")
        with lock:
            ev = pending_acks.get(tx)
            if ev:
                ack_payloads[tx] = data
                ev.set()
    elif msg.topic.endswith("/state"):
        tx = data.get("tx")
        with lock:
            ev = pending_states.get(tx)
            if ev:
                state_payloads[tx] = data
                ev.set()

client.on_connect = on_connect
client.on_message = on_message

def discover(timeout=2.0):
    discovered.clear()
    client.publish(DISCOVER_TOPIC, json.dumps({"from":"hub","timestamp":time.time()}))
    time.sleep(timeout)
    return dict(discovered)

def send_command(device_id, action, params=None, ack_timeout=4.0, state_timeout=4.0):
    params = params or {}
    tx = str(uuid.uuid4())
    payload = {"tx": tx, "action": action, "params": params, "from": "hub", "timestamp": time.time()}
    topic = f"home/device/{device_id}/cmd"
    evt_ack = threading.Event()
    evt_state = threading.Event()
    with lock:
        pending_acks[tx] = evt_ack
        pending_states[tx] = evt_state
    client.publish(topic, json.dumps(payload))
    got_ack = evt_ack.wait(timeout=ack_timeout)
    with lock:
        pending_acks.pop(tx, None)
    ack = ack_payloads.pop(tx, None) if got_ack else None
    got_state = evt_state.wait(timeout=state_timeout)
    with lock:
        pending_states.pop(tx, None)
    state = state_payloads.pop(tx, None) if got_state else None
    return {"tx": tx, "ack": ack, "state": state}

def parse_command_text(text):
    """
    Parses text to (device_id, action, params) using the live discovered map.
    Returns (None, None, None) if parsing failed.
    """
    t = text.lower()
    # quit words
    if any(w in t for w in (" end ", " end.", " end,", " end!", " end?", "end ")) and (t.strip() == "end" or "end" in t.split()):
        return "___QUIT___", None, None
    if any(w in t for w in ("quit", "exit", "stop")):
        return "___QUIT___", None, None
    if t.strip() in ("q", "quit", "exit"):
        return "___QUIT___", None, None

    # help
    if any(kw in t for kw in ("help", "what can i do", "commands", "list commands")):
        return "___HELP___", None, None

    # find device by display name or device id
    device_id = None
    for did, display in discovered.items():
        if display.lower() in t or did.lower() in t:
            device_id = did
            break
    if not device_id:
        # try if user said just device1/device2
        for did in discovered.keys():
            if did.lower() in t:
                device_id = did
                break
    if not device_id:
        return None, None, None

    # actions
    if "off" in t and "on" not in t:
        return device_id, "turn_off", {}
    if "on" in t and "off" not in t:
        return device_id, "turn_on", {}
    if "brightness" in t or "set" in t:
        import re
        m = re.search(r"(\d{1,3})", t)
        if m:
            val = max(0, min(100, int(m.group(1))))
            return device_id, "set_brightness", {"brightness": val}
        return device_id, "set_brightness", {"brightness": 50}
    # fallback: toggle on
    return device_id, "turn_on", {}

def listen_once():
    global mic
    if not HAVE_PYAUDIO or sr is None:
        raise RuntimeError("no-mic")
    if mic is None:
        mic = sr.Microphone()
    with mic as source:
        recognizer.adjust_for_ambient_noise(source, duration=1.0)
        audio = recognizer.listen(source, timeout=8, phrase_time_limit=8)
    return recognizer.recognize_google(audio)

def show_help():
    lines = [
        "Available actions:",
        "- 'turn on <device>'",
        "- 'turn off <device>'",
        "- 'set brightness <number> <device>' (0-100)",
        "- 'help' or 'what can i do' to show this message",
        "- 'q' (typed) or say 'end' to quit"
    ]
    # include discovered devices
    if discovered:
        device_lines = ["Devices:"] + [f"- {did} / {discovered[did]}" for did in discovered]
        lines = device_lines + [""] + lines
    text = "\n".join(lines)
    print(text)
    speak("I can turn devices on or off, set brightness, or tell you this help message.")

def Run():
    print("Hub: Initializing ...")
    # connect with retry until broker is available
    while True:
        try:
            client.connect(BROKER, BROKER_PORT, keepalive=60)
            client.loop_start()
            time.sleep(0.5)
            break
        except Exception:
            print("Hub: Broker not available, retrying...")
            time.sleep(2)

    # initial discovery (allow subscriptions to register)
    time.sleep(0.6)
    discover(timeout=2.0)

    if discovered:
        found_list = ", ".join(f"{did}/{discovered[did]}" for did in discovered)
        print(f"found {len(discovered)} device(s): {found_list}.")
    else:
        print("found 0 device(s).")
    print("Waiting for User Input...")
    print("[RECORDBUTTON]")

    try:
        while True:
            # prompt lets user either type a command or press Enter to use mic
            user = input("Press Enter to record a command, or type command and press Enter: ").strip()
            if user:
                spoken = user
            else:
                try:
                    spoken = listen_once()
                except RuntimeError:
                    # no mic: force typed fallback
                    print("Microphone not available. Please type the command.")
                    spoken = input("Type command: ").strip()
                except sr.UnknownValueError:
                    speak("Sorry, I did not understand.")
                    continue
                except sr.RequestError:
                    speak("Speech recognition service error.")
                    continue
                except Exception:
                    # generic capture failure: ask user to type
                    print("Speech capture failed. Please type the command.")
                    spoken = input("Type command: ").strip()

            if not spoken:
                continue

            # parse and special commands
            device_id, action, params = parse_command_text(spoken)

            if device_id == "___QUIT___":
                speak("Goodbye.")
                break

            if device_id == "___HELP___":
                show_help()
                continue

            if not device_id:
                speak("I couldn't find the device in your command.")
                continue

            # send command and wait for handshake
            print(f"Sending command to {device_id}...")
            result = send_command(device_id, action, params)
            if result["ack"] is None:
                speak("I did not receive confirmation from the device.")
            else:
                speak(f"Command sent to {discovered.get(device_id, device_id)}. Device acknowledged.")
                # optionally speak state if available
                if result["state"]:
                    st = result["state"].get("state", {})
                    speak(f"Device state: power {st.get('power')}, brightness {st.get('brightness')}")
    except KeyboardInterrupt:
        pass
    finally:
        try:
            client.loop_stop()
        except Exception:
            pass

if __name__ == "__main__":
    Run()
