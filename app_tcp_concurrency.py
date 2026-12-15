"""
py -3.14 app_tcp_concurrency.py --port 5000 --num-iter 0
"""
import socket
import threading
import json
import argparse
import time


# ============================================================
# EVALUACION DEL ESTADO DEL AGV
# ============================================================

def evaluate_status(trama):

    if trama["temp_motor"] > 40.0:
        return "ALARM_HIGH_TEMP"

    elif trama["battery"] < 20.0:
        return "ALARM_LOW_BATTERY"

    else:
        return "NORMAL"


# ============================================================
# SERVIDOR TCP MULTIHILO
# ============================================================

class MultithreadedTCPApp:

    def __init__(self, port=5000, num_iter=360):

        self.port = port
        self.num_iter = num_iter
        self.process_delay = 0
        self.stop_event = threading.Event()

    # --------------------------------------------------------
    # ENVIO DE MENSAJES JSON
    # --------------------------------------------------------

    def send_json(self, conn, data):

        mensaje = json.dumps(data) + "\n"
        conn.sendall(mensaje.encode())

    # --------------------------------------------------------
    # ATENCION DE CADA CLIENTE
    # --------------------------------------------------------

    def client_handler_thread(self, conn, addr):

        print("Cliente conectado:", addr)

        iteraciones = 0

        try:

            with conn.makefile("r", encoding="utf-8") as lector:

                while self.num_iter == 0 or iteraciones < self.num_iter:

                    linea = lector.readline()

                    if not linea:
                        break

                    try:

                        trama = json.loads(linea)

                        # Simulacion de tiempo de procesamiento
                        if self.process_delay > 0:
                            time.sleep(self.process_delay)

                        # Evaluar estado del AGV
                        estado = evaluate_status(trama)

                        # Construir ACK
                        ack = {
                            "status": "ACK",
                            "robot_id": trama["robot_id"],
                            "seq": trama["seq"],
                            "server_status": estado
                        }

                        self.send_json(conn, ack)
                        print(f"[TCP] {addr} | {trama['robot_id']} seq={trama['seq']} -> {estado}")
                        


                    except (json.JSONDecodeError, KeyError, TypeError):

                        nack = {
                            "status": "NACK",
                            "reason": "INVALID_JSON"
                        }

                        self.send_json(conn, nack)

                    iteraciones += 1

        except (ConnectionError, OSError) as error:

            print("Error de conexion con", addr, ":", error)

        finally:

            conn.close()
            print("Cliente desconectado:", addr)

    # --------------------------------------------------------
    # EJECUCION DEL SERVIDOR
    # --------------------------------------------------------

    def run_application(self):

        servidor = socket.socket(socket.AF_INET, socket.SOCK_STREAM)

        servidor.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

        direccion_ip = "127.0.0.1"

        servidor.bind((direccion_ip, self.port))

        servidor.listen()
        servidor.settimeout(0.5)

        print("Servidor TCP escuchando en", direccion_ip, self.port)

        hilos = []

        try:

            while not self.stop_event.is_set():

                try:

                    conexion, direccion = servidor.accept()

                    hilo = threading.Thread(
                        target=self.client_handler_thread,
                        args=(conexion, direccion)
                    )

                    hilo.start()
                    hilos.append(hilo)

                except socket.timeout:
                    continue

                except OSError:
                    break

        except KeyboardInterrupt:

            print("\nInterrupcion del servidor")

        finally:

            servidor.close()

            for hilo in hilos:
                hilo.join()

            print("Servidor finalizado")


# ============================================================
# CLIENTE INTERNO DE PRUEBA
# ============================================================

def self_test(port, clients, num_iter):

    def test_client(client_id):

        try:

            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as cliente:

                cliente.connect(("127.0.0.1", port))

                with cliente.makefile("r", encoding="utf-8") as lector:

                    for i in range(num_iter):

                        trama = {
                            "robot_id": "ROBOT_AGV_0" + str(client_id),
                            "seq": i,
                            "temp_motor": 35.0,
                            "battery": 80.0
                        }

                        mensaje = json.dumps(trama) + "\n"

                        cliente.sendall(mensaje.encode("utf-8"))

                        respuesta = lector.readline()

                        if respuesta:
                            print(
                                "Cliente", client_id,
                                "- ACK recibido:", respuesta.strip()
                            )
                        else:
                            break

        except (ConnectionError, OSError) as error:

            print("Error en cliente de prueba:", error)

    hilos = []

    for i in range(clients):

        hilo = threading.Thread(
            target=test_client,
            args=(i + 1,)
        )

        hilo.start()
        hilos.append(hilo)

    for hilo in hilos:
        hilo.join()


# ============================================================
# PROGRAMA PRINCIPAL Y ARGUMENTOS
# ============================================================

if __name__ == "__main__":

    parser = argparse.ArgumentParser(
        description="Servidor TCP multihilo para evaluar AGV"
    )

    parser.add_argument("--port", type=int, default=5000)

    parser.add_argument("--num-iter", type=int, default=360)

    parser.add_argument("--self-test", action="store_true")

    parser.add_argument("--clients", type=int, default=2)

    parser.add_argument("--process-delay", type=float, default=0)

    args = parser.parse_args()

    # Crear aplicacion
    app = MultithreadedTCPApp(
        port=args.port,
        num_iter=args.num_iter
    )

    app.process_delay = args.process_delay

    if args.self_test:

        # Iniciar servidor en segundo plano
        servidor_hilo = threading.Thread(
            target=app.run_application,
            daemon=True
        )

        servidor_hilo.start()

        time.sleep(0.5)

        # Ejecutar clientes de prueba
        self_test(args.port, args.clients, args.num_iter)

        # Solicitar parada del servidor
        app.stop_event.set()

        servidor_hilo.join()

    else:

        app.run_application()

