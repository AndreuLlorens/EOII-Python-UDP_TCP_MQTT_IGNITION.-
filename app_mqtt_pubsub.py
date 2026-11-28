import argparse
import json
import random
import time
from datetime import datetime
from itertools import count as infinite_count

import paho.mqtt.client as mqtt


# ============================================================
# CONFIGURACIÓN
# ============================================================

DEFAULT_BROKER = "127.0.0.1"
DEFAULT_PORT = 1883
DEFAULT_TOPIC_BASE = "planta1/celda1/robots"
DEFAULT_NUM_ITER = 360

DEFAULT_TIMEOUT = 30
CONNECTION_TIMEOUT = 10
SUBSCRIPTION_TIMEOUT = 10


# ============================================================
# CALLBACKS MQTT
# ============================================================

def on_connect(client, userdata, flags, rc):
    """Callback ejecutado cuando el cliente conecta al broker."""

    if rc == 0:
        userdata["connected"] = True
        print("[MQTT] Conectado correctamente al broker")

        subscribe_topic = userdata.get("subscribe_topic")

        if subscribe_topic:
            result, mid = client.subscribe(subscribe_topic, qos=0)

            if result == mqtt.MQTT_ERR_SUCCESS:
                print(f"[MQTT] Solicitando suscripción a: {subscribe_topic}")
            else:
                print("[MQTT] Error al solicitar la suscripción")
    else:
        print(f"[MQTT] Error de conexión. Código: {rc}")


def on_subscribe(client, userdata, mid, granted_qos, properties=None):
    """Callback ejecutado cuando el broker confirma la suscripción."""

    userdata["subscribed"] = True
    print("[MQTT] Suscripción confirmada por el broker.")


def on_message(client, userdata, msg):
    """Callback ejecutado cuando llega un mensaje MQTT."""

    userdata["received_count"] += 1

    try:
        payload = msg.payload.decode("utf-8")
        data = json.loads(payload)

        robot_id = data["robot_id"]
        seq = data["seq"]
        temp_motor = data["temp_motor"]
        battery = data["battery"]
        server_status = data["server_status"]

        userdata["messages"].append(data)

        print(f"[MQTT] {msg.topic} | {robot_id} | seq={seq} | temp={temp_motor} °C | battery={battery} % | status={server_status}")

        # Las alarmas se identifican mediante server_status.
        # El monitor no vuelve a evaluar los umbrales.

        if server_status == "ALARM_HIGH_TEMP":
            userdata["alarm_count"] += 1
            print(f"[ALARMA] {robot_id} seq={seq} ALARM_HIGH_TEMP temp_motor={temp_motor} °C")

        elif server_status == "ALARM_LOW_BATTERY":
            userdata["alarm_count"] += 1
            print(f"[ALARMA] {robot_id} seq={seq} ALARM_LOW_BATTERY battery={battery} %")

    except (UnicodeDecodeError, json.JSONDecodeError, KeyError, TypeError) as error:
        print(f"[MQTT] Mensaje recibido con formato incorrecto: {error}")


# ============================================================
# CREACIÓN Y CONEXIÓN DEL CLIENTE
# ============================================================

def create_mqtt_client(topic_base=None):
    """Crea un cliente MQTT y configura sus callbacks."""

    userdata = {
        "connected": False,
        "subscribed": False,
        "messages": [],
        "received_count": 0,
        "alarm_count": 0
    }

    if topic_base is not None:
        userdata["subscribe_topic"] = f"{topic_base}/+"

    # Compatibilidad con paho-mqtt 1.x y 2.x.
    if hasattr(mqtt, "CallbackAPIVersion"):
        client = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION1)
    else:
        client = mqtt.Client()

    client.user_data_set(userdata)
    client.on_connect = on_connect
    client.on_subscribe = on_subscribe
    client.on_message = on_message

    return client, userdata


def connect_mqtt_client(client, userdata, broker, port):
    """Conecta al broker y espera la confirmación de conexión."""

    print(f"[MQTT] Conectando a {broker}:{port}...")
    client.connect(broker, port, keepalive=60)

    start_time = time.time()

    while not userdata["connected"]:
        if time.time() - start_time > CONNECTION_TIMEOUT:
            raise TimeoutError("No se ha podido establecer conexión con el broker.")

        result = client.loop(timeout=1.0)

        if result != mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError(f"Error durante la conexión MQTT. Código: {result}")


def wait_for_subscription(client, userdata):
    """Espera hasta que el broker confirme la suscripción."""

    start_time = time.time()

    while not userdata["subscribed"]:
        if time.time() - start_time > SUBSCRIPTION_TIMEOUT:
            raise TimeoutError("No se ha recibido la confirmación SUBACK.")

        result = client.loop(timeout=1.0)

        if result != mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError(f"Error esperando SUBACK. Código: {result}")


def disconnect_mqtt_client(client):
    """Desconecta el cliente MQTT de forma segura."""

    try:
        client.disconnect()
        client.loop(timeout=0.1)
    except (OSError, RuntimeError):
        pass


# ============================================================
# RESUMEN
# ============================================================

def print_summary(userdata):
    """Muestra el resumen de recepción."""

    print("\n========== RESUMEN MQTT ==========")
    print(f"Mensajes recibidos: {userdata['received_count']}")
    print(f"Alarmas recibidas:  {userdata['alarm_count']}")
    print("=================================\n")


# ============================================================
# MODO SUSCRIPTOR
# ============================================================

def run_mqtt_demo(broker, port, count, topic_base):
    """
    Ejecuta el monitor MQTT.

    count > 0: recibe un número determinado de mensajes.
    count == 0: funciona indefinidamente hasta Ctrl+C.

    Devuelve la lista de mensajes JSON recibidos.
    """

    client, userdata = create_mqtt_client(topic_base)

    last_message_time = time.time()
    previous_count = 0

    try:
        connect_mqtt_client(client, userdata, broker, port)
        print(f"[MQTT] Escuchando en: {topic_base}/+")

        while count == 0 or userdata["received_count"] < count:
            result = client.loop(timeout=1.0)

            if result != mqtt.MQTT_ERR_SUCCESS:
                raise RuntimeError(f"Error durante la comunicación MQTT. Código: {result}")

            # Actualizamos el temporizador cuando llega un mensaje.
            if userdata["received_count"] != previous_count:
                previous_count = userdata["received_count"]
                last_message_time = time.time()

            # El timeout solo se aplica cuando se espera un número concreto de mensajes.
            if count > 0 and time.time() - last_message_time > DEFAULT_TIMEOUT:
                print("[MQTT] Tiempo de espera agotado.")
                break

    finally:
        disconnect_mqtt_client(client)
        print_summary(userdata)

    return userdata["messages"]


# ============================================================
# GENERACIÓN DE TELEMETRÍA SINTÉTICA
# ============================================================

def generate_telemetry(seq):
    """Genera una trama sintética para probar MQTT."""

    robot_id = random.choice(["ROBOT_AGV_01", "ROBOT_AGV_02"])
    probability = random.random()

    if probability < 0.10:
        server_status = "ALARM_HIGH_TEMP"
        temp_motor = round(random.uniform(40.1, 50.0), 2)
        battery = round(random.uniform(20.0, 100.0), 2)

    elif probability < 0.20:
        server_status = "ALARM_LOW_BATTERY"
        temp_motor = round(random.uniform(20.0, 40.0), 2)
        battery = round(random.uniform(5.0, 19.9), 2)

    else:
        server_status = "NORMAL"
        temp_motor = round(random.uniform(20.0, 40.0), 2)
        battery = round(random.uniform(20.0, 100.0), 2)

    telemetry = {
        "robot_id": robot_id,
        "seq": seq,
        "timestamp": datetime.now().isoformat(),
        "pos_x": round(random.uniform(0.0, 100.0), 2),
        "pos_y": round(random.uniform(0.0, 100.0), 2),
        "battery": battery,
        "temp_motor": temp_motor,
        "status": random.choice(["MOVING", "IDLE", "CHARGING"]),
        "server_status": server_status
    }

    return telemetry


# ============================================================
# MODO PUBLICADOR
# ============================================================

def run_mqtt_publisher(broker, port, count, topic_base):
    """
    Publica telemetría sintética.

    count > 0: publica un número determinado de mensajes.
    count == 0: publica indefinidamente hasta Ctrl+C.
    """

    client, userdata = create_mqtt_client()
    topic = f"{topic_base}/telemetria"
    published_count = 0

    try:
        connect_mqtt_client(client, userdata, broker, port)
        print(f"[MQTT] Publicando en: {topic}")

        sequences = infinite_count(1) if count == 0 else range(1, count + 1)

        for seq in sequences:
            telemetry = generate_telemetry(seq)
            payload = json.dumps(telemetry)
            result = client.publish(topic, payload, qos=0)

            if result.rc != mqtt.MQTT_ERR_SUCCESS:
                raise RuntimeError(f"Error publicando mensaje. Código: {result.rc}")

            published_count += 1
            print(f"[PUB] Mensaje {seq} publicado ({telemetry['robot_id']})")

            loop_result = client.loop(timeout=0.1)

            if loop_result != mqtt.MQTT_ERR_SUCCESS:
                raise RuntimeError(f"Error durante la publicación. Código: {loop_result}")

    finally:
        disconnect_mqtt_client(client)
        print("\n========== RESUMEN PUBLICADOR ==========")
        print(f"Mensajes publicados: {published_count}")
        print("========================================\n")


# ============================================================
# MODO PUBLICADOR + SUSCRIPTOR
# ============================================================

def run_mqtt_both(broker, port, count, topic_base):
    """
    Ejecuta un publicador y un suscriptor con el mismo cliente.

    El cliente recibe sus propios mensajes publicados porque
    está suscrito a topic_base/+.
    """

    client, userdata = create_mqtt_client(topic_base)
    topic = f"{topic_base}/telemetria"
    published_count = 0

    try:
        connect_mqtt_client(client, userdata, broker, port)

        # Es importante esperar al SUBACK antes de publicar.
        wait_for_subscription(client, userdata)

        print(f"[MQTT] Publicando en: {topic}")
        print(f"[MQTT] Escuchando en: {topic_base}/+")

        sequences = infinite_count(1) if count == 0 else range(1, count + 1)

        for seq in sequences:
            telemetry = generate_telemetry(seq)
            payload = json.dumps(telemetry)
            result = client.publish(topic, payload, qos=0)

            if result.rc != mqtt.MQTT_ERR_SUCCESS:
                raise RuntimeError(f"Error publicando mensaje. Código: {result.rc}")

            published_count += 1
            print(f"[PUB] Mensaje {seq} publicado")

            # Procesa la red y permite recibir los mensajes propios.
            loop_result = client.loop(timeout=0.1)

            if loop_result != mqtt.MQTT_ERR_SUCCESS:
                raise RuntimeError(f"Error durante la comunicación MQTT. Código: {loop_result}")

        # En modo finito esperamos a recibir los mensajes publicados.
        if count > 0:
            last_message_time = time.time()
            previous_count = userdata["received_count"]

            while userdata["received_count"] < published_count:
                result = client.loop(timeout=1.0)

                if result != mqtt.MQTT_ERR_SUCCESS:
                    raise RuntimeError(f"Error esperando mensajes. Código: {result}")

                if userdata["received_count"] != previous_count:
                    previous_count = userdata["received_count"]
                    last_message_time = time.time()

                if time.time() - last_message_time > DEFAULT_TIMEOUT:
                    print("[MQTT] Tiempo de espera agotado.")
                    break

    finally:
        disconnect_mqtt_client(client)
        print_summary(userdata)
        print(f"Mensajes publicados: {published_count}")


# ============================================================
# VALIDACIÓN DE ARGUMENTOS
# ============================================================

def non_negative_int(value):
    """Acepta enteros mayores o iguales que cero."""

    try:
        number = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError("Debe ser un número entero.")

    if number < 0:
        raise argparse.ArgumentTypeError("El valor debe ser mayor o igual que 0.")

    return number


def valid_port(value):
    """Valida que el puerto esté entre 1 y 65535."""

    try:
        port = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError("El puerto debe ser un número entero.")

    if not 1 <= port <= 65535:
        raise argparse.ArgumentTypeError("El puerto debe estar entre 1 y 65535.")

    return port


# ============================================================
# ARGUMENTOS CLI
# ============================================================

def parse_args():
    parser = argparse.ArgumentParser(description="Monitor y publicador MQTT de telemetría.")
    parser.add_argument("--port", type=valid_port, default=DEFAULT_PORT, help="Puerto del broker MQTT.")
    parser.add_argument("--mode", choices=["sub", "pub", "both"], default="sub", help="Modo de ejecución.")
    parser.add_argument("--topic-base", type=str, default=DEFAULT_TOPIC_BASE, help="Prefijo de los topics MQTT.")
    parser.add_argument("--num-iter", type=non_negative_int, default=DEFAULT_NUM_ITER, help="Número de iteraciones. 0 significa ejecución indefinida.")

    args = parser.parse_args()
    args.topic_base = args.topic_base.strip().rstrip("/")

    if not args.topic_base:
        parser.error("--topic-base no puede estar vacío.")

    return args


# ============================================================
# MAIN
# ============================================================

def main():
    args = parse_args()

    try:
        if args.mode == "sub":
            run_mqtt_demo(DEFAULT_BROKER, args.port, args.num_iter, args.topic_base)

        elif args.mode == "pub":
            run_mqtt_publisher(DEFAULT_BROKER, args.port, args.num_iter, args.topic_base)

        elif args.mode == "both":
            run_mqtt_both(DEFAULT_BROKER, args.port, args.num_iter, args.topic_base)

    except KeyboardInterrupt:
        print("\n[MQTT] Interrupción manual. Cerrando programa...")

    except (OSError, RuntimeError, TimeoutError, ValueError) as error:
        print(f"\n[MQTT] Error: {error}")


if __name__ == "__main__":
    main()
