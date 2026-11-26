<<<<<<< HEAD
<<<<<<< HEAD

import socket
import json
import argparse
import paho.mqtt.client as mqtt

from asyncua.sync import Client


class DataGatewayBridge:
    """
    Pasarela de integración del robot AGV.

    Recibe telemetría mediante UDP y la distribuye a tres servicios:

        1. TCP: envía los datos al servidor que calcula las alarmas.
        2. MQTT: publica la telemetría para los sistemas suscritos.
        3. OPC UA: actualiza las variables del robot en el servidor OPC UA.

    Las conexiones TCP, MQTT y OPC UA se mantienen abiertas
    mientras sea posible. No se crean de nuevo para cada mensaje.
    """

    def __init__(self, udp_port=3000, tcp_port=5000,
                 num_iter=360, mqtt_port=1883, opcua_port=4840):

        # ---------------------------------------------------------
        # 1. CONFIGURACIÓN GENERAL
        # ---------------------------------------------------------

        # Guardamos los puertos recibidos como argumentos.
        self.udp_port = udp_port
        self.tcp_port = tcp_port
        self.mqtt_port = mqtt_port
        self.opcua_port = opcua_port

        # Número máximo de mensajes que procesará el Bridge.
        # Si es 0, trabajará indefinidamente.
        self.num_iter = num_iter

        # Todos los servicios se ejecutan inicialmente en localhost.
        self.host = "127.0.0.1"

        # Topic donde publicaremos los datos del robot.
        self.topic = "planta1/celda1/robots/telemetria"

        # Dirección completa del servidor OPC UA.
        self.opcua_url = (
            f"opc.tcp://{self.host}:{self.opcua_port}"
            "/freeopcua/server/"
        )

        # ---------------------------------------------------------
        # 2. VARIABLES PARA LAS CONEXIONES
        # ---------------------------------------------------------

        # Socket que recibe los mensajes UDP del sensor.
        self.udp_socket = None

        # Socket TCP que comunica con el servidor de control.
        self.tcp_socket = None

        # Fichero asociado al socket TCP.
        # Nos permite leer respuestas completas terminadas en \n.
        self.tcp_file = None

        # Cliente MQTT.
        self.mqtt_client = None

        # Cliente OPC UA.
        self.opcua_client = None

        # Guardaremos aquí los nodos OPC UA que utilizaremos.
        self.opcua_nodes = {}

    # =============================================================
    # 3. CONEXIÓN TCP
    # =============================================================

    def _conectar_tcp(self):
        """
        Establece una conexión TCP persistente con el servidor.

        Se llama al arrancar y cuando se pierde la conexión.
        """

        try:
            # Creamos una conexión TCP con un tiempo máximo de espera.
            self.tcp_socket = socket.create_connection(
                (self.host, self.tcp_port),
                timeout=5
            )

            # El socket tendrá un tiempo máximo de espera para
            # recibir la respuesta del servidor.
            self.tcp_socket.settimeout(5)

            # Creamos un objeto de lectura de texto.
            # readline() permitirá recibir una trama completa
            # hasta encontrar el carácter de nueva línea.
            self.tcp_file = self.tcp_socket.makefile(
                "r",
                encoding="utf-8"
            )

            print(
                f"[BRIDGE] Conectado al servidor TCP "
                f"{self.host}:{self.tcp_port}"
            )

            return True

        except OSError as error:
            print(f"[BRIDGE] Error conectando por TCP: {error}")

            self._cerrar_tcp()
            return False

    def _cerrar_tcp(self):
        """
        Cierra correctamente el fichero de lectura y el socket TCP.
        """

        if self.tcp_file is not None:
            try:
                self.tcp_file.close()
            except OSError:
                pass

            self.tcp_file = None

        if self.tcp_socket is not None:
            try:
                self.tcp_socket.close()
            except OSError:
                pass

            self.tcp_socket = None

    def _enviar_tcp(self, robot_data):
        """
        Envía una trama JSON al servidor TCP y espera su respuesta.

        La trama termina en \\n porque el servidor utiliza
        readline() para identificar el final de cada mensaje.

        Si el servidor devuelve un ACK, recuperamos server_status.
        Si no responde o devuelve NACK, utilizamos SIN_EVALUAR.
        """

        # Si no existe conexión, intentamos establecerla.
        if self.tcp_socket is None:
            if not self._conectar_tcp():
                return "SIN_EVALUAR"

        try:
            # Convertimos el diccionario recibido a JSON.
            message = json.dumps(robot_data, ensure_ascii=False)

            # Añadimos el salto de línea que delimita la trama.
            message += "\n"

            # Enviamos la trama al servidor TCP.
            self.tcp_socket.sendall(message.encode("utf-8"))

            # Esperamos la respuesta completa del servidor.
            response = self.tcp_file.readline()

            # Si no recibimos nada, consideramos que no hay respuesta.
            if not response:
                raise ConnectionError("El servidor TCP no ha respondido")

            # Convertimos la respuesta JSON a diccionario.
            ack = json.loads(response)

            # Solamente aceptamos una respuesta ACK.
            if ack.get("status") == "ACK":

                # Recuperamos el estado calculado por el servidor.
                server_status = ack.get("server_status")

                if server_status:
                    print(
                        f"[BRIDGE] Respuesta TCP: {server_status}"
                    )
                    return server_status

            # Si recibimos NACK o una respuesta incorrecta,
            # la telemetría queda sin evaluar.
            print("[BRIDGE] TCP ha devuelto NACK o una respuesta inválida")

            return "SIN_EVALUAR"

        except (OSError, ValueError, ConnectionError) as error:

            print(f"[BRIDGE] Error en comunicación TCP: {error}")

            # Cerramos la conexión defectuosa.
            # Se intentará reconectar al procesar el siguiente mensaje.
            self._cerrar_tcp()

            return "SIN_EVALUAR"

    # =============================================================
    # 4. CONEXIÓN MQTT
    # =============================================================

    def _conectar_mqtt(self):
        """
        Conecta el Bridge con el broker MQTT.

        loop_start() inicia un hilo interno que mantiene la
        comunicación MQTT y gestiona los mensajes de red.
        """

        try:
            # Creamos el cliente MQTT.
            self.mqtt_client = mqtt.Client()

            # Conectamos con el broker.
            self.mqtt_client.connect(
                self.host,
                self.mqtt_port,
                60
            )

            # Iniciamos el bucle de comunicación en segundo plano.
            self.mqtt_client.loop_start()

            print(
                f"[BRIDGE] Conectado al broker MQTT "
                f"{self.host}:{self.mqtt_port}"
            )

            return True

        except (OSError, ValueError) as error:
            print(f"[BRIDGE] Error conectando con MQTT: {error}")

            self.mqtt_client = None
            return False

    def _publicar_mqtt(self, robot_data):
        """
        Publica la telemetría completa del robot en el topic MQTT.
        """

        # Si no hay cliente MQTT, no podemos publicar.
        if self.mqtt_client is None:
            print("[BRIDGE] MQTT no disponible. Se omite la publicación.")
            return

        try:
            # Convertimos los datos a una cadena JSON.
            message = json.dumps(robot_data, ensure_ascii=False)

            # Publicamos el mensaje en el topic del proyecto.
            resultado = self.mqtt_client.publish(
                self.topic,
                message
            )

            # Comprobamos si la publicación ha podido iniciarse.
            if resultado.rc == mqtt.MQTT_ERR_SUCCESS:
                print(f"[BRIDGE] Mensaje publicado en MQTT: {self.topic}")
            else:
                print(
                    f"[BRIDGE] No se ha podido publicar en MQTT. "
                    f"Código: {resultado.rc}"
                )

        except (OSError, ValueError) as error:
            print(f"[BRIDGE] Error publicando en MQTT: {error}")

    # =============================================================
    # 5. CONEXIÓN OPC UA
    # =============================================================

    def _conectar_opcua(self):
        """
        Conecta el cliente del Bridge con el servidor OPC UA.

        Busca el objeto Robot1 y sus variables.

        IMPORTANTE:
        Los nombres de las variables y el índice de namespace
        deben coincidir con los que creemos en app_opcua_server.py.
        En este ejemplo suponemos namespace 2.
        """

        try:
            # Creamos el cliente OPC UA.
            self.opcua_client = Client(self.opcua_url)

            # Abrimos la conexión con el servidor.
            self.opcua_client.connect()

            # Obtenemos el nodo Objects del servidor.
            objects = self.opcua_client.get_objects_node()

            # Buscamos el objeto Robot1 dentro de Objects.
            robot = objects.get_child(["2:Robot1"])

            # Guardamos referencias a las variables del robot.
            # Así no necesitamos buscarlas en cada mensaje.
            self.opcua_nodes = {
                "position": robot.get_child(["2:Position"]),
                "battery": robot.get_child(["2:Battery"]),
                "temp_motor": robot.get_child(["2:TempMotor"]),
                "state": robot.get_child(["2:State"]),
                "seq": robot.get_child(["2:Seq"]),
                "robot_id": robot.get_child(["2:RobotID"])
            }

            print(f"[BRIDGE] Conectado al servidor OPC UA: {self.opcua_url}")

            return True

        except Exception as error:
            print(f"[BRIDGE] Error conectando con OPC UA: {error}")

            # Si la conexión se ha abierto parcialmente,
            # intentamos cerrarla.
            self._cerrar_opcua()

            return False

    def _cerrar_opcua(self):
        """
        Cierra la conexión OPC UA si existe.
        """

        if self.opcua_client is not None:
            try:
                self.opcua_client.disconnect()
            except Exception:
                pass

            self.opcua_client = None
            self.opcua_nodes = {}

    def _escribir_opcua(self, robot_data):
        """
        Actualiza las variables del objeto Robot1 en OPC UA.

        Cada valor recibido por UDP se escribe en su variable
        correspondiente del servidor.
        """

        # Si no hay conexión, intentamos recuperarla.
        if self.opcua_client is None:
            if not self._conectar_opcua():
                return

        try:
            # Escribimos la posición del robot.
            self.opcua_nodes["position"].write_value(
                float(robot_data["position"])
            )

            # Escribimos el porcentaje de batería.
            self.opcua_nodes["battery"].write_value(
                float(robot_data["battery"])
            )

            # Escribimos la temperatura del motor.
            self.opcua_nodes["temp_motor"].write_value(
                float(robot_data["temp_motor"])
            )

            # Escribimos el estado de funcionamiento.
            self.opcua_nodes["state"].write_value(
                str(robot_data["state"])
            )

            # Escribimos el número de secuencia.
            self.opcua_nodes["seq"].write_value(
                int(robot_data["seq"])
            )

            # Escribimos el identificador del robot.
            self.opcua_nodes["robot_id"].write_value(
                str(robot_data["robot_id"])
            )

            print("[BRIDGE] Variables de Robot1 actualizadas en OPC UA")

        except Exception as error:
            print(f"[BRIDGE] Error escribiendo en OPC UA: {error}")

            # Cerramos la conexión para poder intentar recuperarla
            # cuando llegue el siguiente mensaje.
            self._cerrar_opcua()

    # =============================================================
    # 6. RECEPCIÓN Y PROCESAMIENTO UDP
    # =============================================================

    def start_bridge(self):
        """
        Método principal del Bridge.

        1. Abre el socket UDP.
        2. Intenta conectar TCP, MQTT y OPC UA.
        3. Espera mensajes del sensor.
        4. Envía cada mensaje a los tres servicios.
        5. Se detiene al alcanzar num_iter o al pulsar Ctrl+C.
        """

        try:
            # -----------------------------------------------------
            # PASO 1: CREAR Y CONFIGURAR EL SOCKET UDP
            # -----------------------------------------------------

            self.udp_socket = socket.socket(
                socket.AF_INET,
                socket.SOCK_DGRAM
            )

            # Asociamos el socket a la IP y al puerto configurados.
            self.udp_socket.bind((self.host, self.udp_port))

            print(
                f"[BRIDGE] Escuchando UDP en "
                f"{self.host}:{self.udp_port}"
            )

            # -----------------------------------------------------
            # PASO 2: ABRIR LAS CONEXIONES CON LOS SERVICIOS
            # -----------------------------------------------------

            # Las conexiones se intentan abrir una sola vez al inicio.
            # Si algún servicio no está disponible, el Bridge continúa.

            self._conectar_tcp()
            self._conectar_mqtt()
            self._conectar_opcua()

            # -----------------------------------------------------
            # PASO 3: INICIAR EL BUCLE DE RECEPCIÓN
            # -----------------------------------------------------

            procesados = 0

            while self.num_iter == 0 or procesados < self.num_iter:

                # Esperamos un datagrama UDP de hasta 4096 bytes.
                data, address = self.udp_socket.recvfrom(4096)

                print(f"\n[BRIDGE] Mensaje recibido desde {address}")

                try:
                    # Decodificamos los bytes recibidos.
                    message = data.decode("utf-8")

                    # Convertimos el JSON a un diccionario Python.
                    robot_data = json.loads(message)

                    # Comprobamos que el mensaje es un objeto JSON.
                    if not isinstance(robot_data, dict):
                        raise ValueError("El JSON recibido no es un objeto")

                    # Comprobamos que están presentes los campos necesarios.
                    required_fields = [
                        "robot_id",
                        "seq",
                        "position",
                        "battery",
                        "temp_motor",
                        "state"
                    ]

                    for field in required_fields:
                        if field not in robot_data:
                            raise ValueError(
                                f"Falta el campo obligatorio: {field}"
                            )

                except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as error:
                    # Si el mensaje está mal formado, lo descartamos.
                    print(f"[BRIDGE] Mensaje UDP inválido: {error}")
                    continue

                # -------------------------------------------------
                # PASO 4: ENVIAR LOS DATOS AL SERVIDOR TCP
                # -------------------------------------------------

                # El servidor TCP calcula si hay alarma de temperatura,
                # alarma de batería o funcionamiento normal.
                server_status = self._enviar_tcp(robot_data)

                # Añadimos a la trama el estado calculado por TCP.
                # Si TCP no ha respondido, será SIN_EVALUAR.
                robot_data["server_status"] = server_status

                # -------------------------------------------------
                # PASO 5: PUBLICAR LOS DATOS MEDIANTE MQTT
                # -------------------------------------------------

                # Publicamos la trama completa, incluyendo server_status.
                self._publicar_mqtt(robot_data)

                # -------------------------------------------------
                # PASO 6: ACTUALIZAR LAS VARIABLES MEDIANTE OPC UA
                # -------------------------------------------------

                # Escribimos las variables del robot en el servidor OPC UA.
                self._escribir_opcua(robot_data)

                # -------------------------------------------------
                # PASO 7: ACTUALIZAR EL CONTADOR
                # -------------------------------------------------

                procesados += 1

                print(
                    f"[BRIDGE] Mensaje procesado "
                    f"{procesados}/{self.num_iter if self.num_iter != 0 else '∞'}"
                )

            print("[BRIDGE] Se ha alcanzado el número máximo de mensajes.")

        except KeyboardInterrupt:
            # Permite detener el Bridge con Ctrl+C.
            print("\n[BRIDGE] Deteniendo el servicio...")

        except OSError as error:
            # Por ejemplo, puerto UDP ocupado o error de socket.
            print(f"[BRIDGE] Error de socket: {error}")

        finally:
            # -----------------------------------------------------
            # PASO 8: CERRAR TODOS LOS RECURSOS
            # -----------------------------------------------------

            print("[BRIDGE] Cerrando conexiones...")

            # Cerramos UDP.
            if self.udp_socket is not None:
                self.udp_socket.close()
                self.udp_socket = None

            # Cerramos TCP.
            self._cerrar_tcp()

            # Detenemos el bucle MQTT y desconectamos el cliente.
            if self.mqtt_client is not None:
                try:
                    self.mqtt_client.loop_stop()
                    self.mqtt_client.disconnect()
                except Exception as error:
                    print(f"[BRIDGE] Error cerrando MQTT: {error}")

                self.mqtt_client = None

            # Cerramos OPC UA.
            self._cerrar_opcua()

            print("[BRIDGE] Bridge detenido correctamente.")


# =============================================================
# 7. PROGRAMA PRINCIPAL Y ARGUMENTOS POR CONSOLA
# =============================================================

if __name__ == "__main__":

    # Creamos el analizador de argumentos.
    parser = argparse.ArgumentParser(
        description="Pasarela de integración del robot AGV"
    )

    # Puerto UDP donde escucha el Bridge.
    parser.add_argument(
        "--udp-port",
        type=int,
        default=3000,
        help="Puerto UDP de recepción (por defecto: 3000)"
    )

    # Puerto TCP del servidor de control.
    parser.add_argument(
        "--tcp-port",
        type=int,
        default=5000,
        help="Puerto TCP del servidor (por defecto: 5000)"
    )

    # Puerto del broker MQTT.
    parser.add_argument(
        "--mqtt-port",
        type=int,
        default=1883,
        help="Puerto MQTT (por defecto: 1883)"
    )

    # Puerto del servidor OPC UA.
    parser.add_argument(
        "--opcua-port",
        type=int,
        default=4840,
        help="Puerto OPC UA (por defecto: 4840)"
    )

    # Número de mensajes que se procesarán.
    # El valor 0 significa ejecución indefinida.
    parser.add_argument(
        "--num-iter",
        type=int,
        default=360,
        help="Número de mensajes a procesar; 0 significa infinito"
    )

    # Recuperamos los argumentos introducidos por consola.
    args = parser.parse_args()

    # Comprobamos que el número de iteraciones no sea negativo.
    if args.num_iter < 0:
        parser.error("--num-iter no puede ser negativo")

    # Creamos una instancia de la clase DataGatewayBridge.
    bridge = DataGatewayBridge(
        udp_port=args.udp_port,
        tcp_port=args.tcp_port,
        mqtt_port=args.mqtt_port,
        opcua_port=args.opcua_port,
        num_iter=args.num_iter
    )

    # Iniciamos el Bridge.
    bridge.start_bridge()
=======
=======
>>>>>>> 705d383 (Commit only with the class of UDP the var doesn't change there are constants)
"""


"""


import socket
import json
import argparse
import paho.mqtt.client as mqtt

from asyncua.sync import Client


class DataGatewayBridge:
    """
    Pasarela de integración del robot AGV.

    Recibe telemetría mediante UDP y la distribuye a tres servicios:

        1. TCP: envía los datos al servidor que calcula las alarmas.
        2. MQTT: publica la telemetría para los sistemas suscritos.
        3. OPC UA: actualiza las variables del robot en el servidor OPC UA.

    Las conexiones TCP, MQTT y OPC UA se mantienen abiertas
    mientras sea posible. No se crean de nuevo para cada mensaje.
    """

    def __init__(self, udp_port=3000, tcp_port=5000,
                 num_iter=360, mqtt_port=1883, opcua_port=4840):

        # ---------------------------------------------------------
        # 1. CONFIGURACIÓN GENERAL
        # ---------------------------------------------------------

        # Guardamos los puertos recibidos como argumentos.
        self.udp_port = udp_port
        self.tcp_port = tcp_port
        self.mqtt_port = mqtt_port
        self.opcua_port = opcua_port

        # Número máximo de mensajes que procesará el Bridge.
        # Si es 0, trabajará indefinidamente.
        self.num_iter = num_iter

        # Todos los servicios se ejecutan inicialmente en localhost.
        self.host = "127.0.0.1"

        # Topic donde publicaremos los datos del robot.
        self.topic = "planta1/celda1/robots/telemetria"

        # Dirección completa del servidor OPC UA.
        self.opcua_url = (
            f"opc.tcp://{self.host}:{self.opcua_port}"
            "/freeopcua/server/"
        )

        # ---------------------------------------------------------
        # 2. VARIABLES PARA LAS CONEXIONES
        # ---------------------------------------------------------

        # Socket que recibe los mensajes UDP del sensor.
        self.udp_socket = None

        # Socket TCP que comunica con el servidor de control.
        self.tcp_socket = None

        # Fichero asociado al socket TCP.
        # Nos permite leer respuestas completas terminadas en \n.
        self.tcp_file = None

        # Cliente MQTT.
        self.mqtt_client = None

        # Cliente OPC UA.
        self.opcua_client = None

        # Guardaremos aquí los nodos OPC UA que utilizaremos.
        self.opcua_nodes = {}

    # =============================================================
    # 3. CONEXIÓN TCP
    # =============================================================

    def _conectar_tcp(self):
        """
        Establece una conexión TCP persistente con el servidor.

        Se llama al arrancar y cuando se pierde la conexión.
        """

        try:
            # Creamos una conexión TCP con un tiempo máximo de espera.
            self.tcp_socket = socket.create_connection(
                (self.host, self.tcp_port),
                timeout=5
            )

            # El socket tendrá un tiempo máximo de espera para
            # recibir la respuesta del servidor.
            self.tcp_socket.settimeout(5)

            # Creamos un objeto de lectura de texto.
            # readline() permitirá recibir una trama completa
            # hasta encontrar el carácter de nueva línea.
            self.tcp_file = self.tcp_socket.makefile(
                "r",
                encoding="utf-8"
            )

            print(
                f"[BRIDGE] Conectado al servidor TCP "
                f"{self.host}:{self.tcp_port}"
            )

            return True

        except OSError as error:
            print(f"[BRIDGE] Error conectando por TCP: {error}")

            self._cerrar_tcp()
            return False

    def _cerrar_tcp(self):
        """
        Cierra correctamente el fichero de lectura y el socket TCP.
        """

        if self.tcp_file is not None:
            try:
                self.tcp_file.close()
            except OSError:
                pass

            self.tcp_file = None

        if self.tcp_socket is not None:
            try:
                self.tcp_socket.close()
            except OSError:
                pass

            self.tcp_socket = None

    def _enviar_tcp(self, robot_data):
        """
        Envía una trama JSON al servidor TCP y espera su respuesta.

        La trama termina en \\n porque el servidor utiliza
        readline() para identificar el final de cada mensaje.

        Si el servidor devuelve un ACK, recuperamos server_status.
        Si no responde o devuelve NACK, utilizamos SIN_EVALUAR.
        """

        # Si no existe conexión, intentamos establecerla.
        if self.tcp_socket is None:
            if not self._conectar_tcp():
                return "SIN_EVALUAR"

        try:
            # Convertimos el diccionario recibido a JSON.
            message = json.dumps(robot_data, ensure_ascii=False)

            # Añadimos el salto de línea que delimita la trama.
            message += "\n"

            # Enviamos la trama al servidor TCP.
            self.tcp_socket.sendall(message.encode("utf-8"))

            # Esperamos la respuesta completa del servidor.
            response = self.tcp_file.readline()

            # Si no recibimos nada, consideramos que no hay respuesta.
            if not response:
                raise ConnectionError("El servidor TCP no ha respondido")

            # Convertimos la respuesta JSON a diccionario.
            ack = json.loads(response)

            # Solamente aceptamos una respuesta ACK.
            if ack.get("status") == "ACK":

                # Recuperamos el estado calculado por el servidor.
                server_status = ack.get("server_status")

                if server_status:
                    print(
                        f"[BRIDGE] Respuesta TCP: {server_status}"
                    )
                    return server_status

            # Si recibimos NACK o una respuesta incorrecta,
            # la telemetría queda sin evaluar.
            print("[BRIDGE] TCP ha devuelto NACK o una respuesta inválida")

            return "SIN_EVALUAR"

        except (OSError, ValueError, ConnectionError) as error:

            print(f"[BRIDGE] Error en comunicación TCP: {error}")

            # Cerramos la conexión defectuosa.
            # Se intentará reconectar al procesar el siguiente mensaje.
            self._cerrar_tcp()

            return "SIN_EVALUAR"

    # =============================================================
    # 4. CONEXIÓN MQTT
    # =============================================================

    def _conectar_mqtt(self):
        """
        Conecta el Bridge con el broker MQTT.

        loop_start() inicia un hilo interno que mantiene la
        comunicación MQTT y gestiona los mensajes de red.
        """

        try:
            # Creamos el cliente MQTT.
            self.mqtt_client = mqtt.Client()

            # Conectamos con el broker.
            self.mqtt_client.connect(
                self.host,
                self.mqtt_port,
                60
            )

            # Iniciamos el bucle de comunicación en segundo plano.
            self.mqtt_client.loop_start()

            print(
                f"[BRIDGE] Conectado al broker MQTT "
                f"{self.host}:{self.mqtt_port}"
            )

            return True

        except (OSError, ValueError) as error:
            print(f"[BRIDGE] Error conectando con MQTT: {error}")

            self.mqtt_client = None
            return False

    def _publicar_mqtt(self, robot_data):
        """
        Publica la telemetría completa del robot en el topic MQTT.
        """

        # Si no hay cliente MQTT, no podemos publicar.
        if self.mqtt_client is None:
            print("[BRIDGE] MQTT no disponible. Se omite la publicación.")
            return

        try:
            # Convertimos los datos a una cadena JSON.
            message = json.dumps(robot_data, ensure_ascii=False)

            # Publicamos el mensaje en el topic del proyecto.
            resultado = self.mqtt_client.publish(
                self.topic,
                message
            )

            # Comprobamos si la publicación ha podido iniciarse.
            if resultado.rc == mqtt.MQTT_ERR_SUCCESS:
                print(f"[BRIDGE] Mensaje publicado en MQTT: {self.topic}")
            else:
                print(
                    f"[BRIDGE] No se ha podido publicar en MQTT. "
                    f"Código: {resultado.rc}"
                )

        except (OSError, ValueError) as error:
            print(f"[BRIDGE] Error publicando en MQTT: {error}")

    # =============================================================
    # 5. CONEXIÓN OPC UA
    # =============================================================

    def _conectar_opcua(self):
        """
        Conecta el cliente del Bridge con el servidor OPC UA.

        Busca el objeto Robot1 y sus variables.

        IMPORTANTE:
        Los nombres de las variables y el índice de namespace
        deben coincidir con los que creemos en app_opcua_server.py.
        En este ejemplo suponemos namespace 2.
        """

        try:
            # Creamos el cliente OPC UA.
            self.opcua_client = Client(self.opcua_url)

            # Abrimos la conexión con el servidor.
            self.opcua_client.connect()

            # Obtenemos el nodo Objects del servidor.
            objects = self.opcua_client.get_objects_node()

            # Buscamos el objeto Robot1 dentro de Objects.
            robot = objects.get_child(["2:Robot1"])

            # Guardamos referencias a las variables del robot.
            # Así no necesitamos buscarlas en cada mensaje.
            self.opcua_nodes = {
                "position": robot.get_child(["2:Position"]),
                "battery": robot.get_child(["2:Battery"]),
                "temp_motor": robot.get_child(["2:TempMotor"]),
                "state": robot.get_child(["2:State"]),
                "seq": robot.get_child(["2:Seq"]),
                "robot_id": robot.get_child(["2:RobotID"])
            }

            print(f"[BRIDGE] Conectado al servidor OPC UA: {self.opcua_url}")

            return True

        except Exception as error:
            print(f"[BRIDGE] Error conectando con OPC UA: {error}")

            # Si la conexión se ha abierto parcialmente,
            # intentamos cerrarla.
            self._cerrar_opcua()

            return False

    def _cerrar_opcua(self):
        """
        Cierra la conexión OPC UA si existe.
        """

        if self.opcua_client is not None:
            try:
                self.opcua_client.disconnect()
            except Exception:
                pass

            self.opcua_client = None
            self.opcua_nodes = {}

    def _escribir_opcua(self, robot_data):
        """
        Actualiza las variables del objeto Robot1 en OPC UA.

        Cada valor recibido por UDP se escribe en su variable
        correspondiente del servidor.
        """

        # Si no hay conexión, intentamos recuperarla.
        if self.opcua_client is None:
            if not self._conectar_opcua():
                return

        try:
            # Escribimos la posición del robot.
            self.opcua_nodes["position"].write_value(
                float(robot_data["position"])
            )

            # Escribimos el porcentaje de batería.
            self.opcua_nodes["battery"].write_value(
                float(robot_data["battery"])
            )

            # Escribimos la temperatura del motor.
            self.opcua_nodes["temp_motor"].write_value(
                float(robot_data["temp_motor"])
            )

            # Escribimos el estado de funcionamiento.
            self.opcua_nodes["state"].write_value(
                str(robot_data["state"])
            )

            # Escribimos el número de secuencia.
            self.opcua_nodes["seq"].write_value(
                int(robot_data["seq"])
            )

            # Escribimos el identificador del robot.
            self.opcua_nodes["robot_id"].write_value(
                str(robot_data["robot_id"])
            )

            print("[BRIDGE] Variables de Robot1 actualizadas en OPC UA")

        except Exception as error:
            print(f"[BRIDGE] Error escribiendo en OPC UA: {error}")

            # Cerramos la conexión para poder intentar recuperarla
            # cuando llegue el siguiente mensaje.
            self._cerrar_opcua()

    # =============================================================
    # 6. RECEPCIÓN Y PROCESAMIENTO UDP
    # =============================================================

    def start_bridge(self):
        """
        Método principal del Bridge.

        1. Abre el socket UDP.
        2. Intenta conectar TCP, MQTT y OPC UA.
        3. Espera mensajes del sensor.
        4. Envía cada mensaje a los tres servicios.
        5. Se detiene al alcanzar num_iter o al pulsar Ctrl+C.
        """

        try:
            # -----------------------------------------------------
            # PASO 1: CREAR Y CONFIGURAR EL SOCKET UDP
            # -----------------------------------------------------

            self.udp_socket = socket.socket(
                socket.AF_INET,
                socket.SOCK_DGRAM
            )

            # Asociamos el socket a la IP y al puerto configurados.
            self.udp_socket.bind((self.host, self.udp_port))

            print(
                f"[BRIDGE] Escuchando UDP en "
                f"{self.host}:{self.udp_port}"
            )

            # -----------------------------------------------------
            # PASO 2: ABRIR LAS CONEXIONES CON LOS SERVICIOS
            # -----------------------------------------------------

            # Las conexiones se intentan abrir una sola vez al inicio.
            # Si algún servicio no está disponible, el Bridge continúa.

            self._conectar_tcp()
            self._conectar_mqtt()
            self._conectar_opcua()

            # -----------------------------------------------------
            # PASO 3: INICIAR EL BUCLE DE RECEPCIÓN
            # -----------------------------------------------------

            procesados = 0

            while self.num_iter == 0 or procesados < self.num_iter:

                # Esperamos un datagrama UDP de hasta 4096 bytes.
                data, address = self.udp_socket.recvfrom(4096)

                print(f"\n[BRIDGE] Mensaje recibido desde {address}")

                try:
                    # Decodificamos los bytes recibidos.
                    message = data.decode("utf-8")

                    # Convertimos el JSON a un diccionario Python.
                    robot_data = json.loads(message)

                    # Comprobamos que el mensaje es un objeto JSON.
                    if not isinstance(robot_data, dict):
                        raise ValueError("El JSON recibido no es un objeto")

                    # Comprobamos que están presentes los campos necesarios.
                    required_fields = [
                        "robot_id",
                        "seq",
                        "position",
                        "battery",
                        "temp_motor",
                        "state"
                    ]

                    for field in required_fields:
                        if field not in robot_data:
                            raise ValueError(
                                f"Falta el campo obligatorio: {field}"
                            )

                except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as error:
                    # Si el mensaje está mal formado, lo descartamos.
                    print(f"[BRIDGE] Mensaje UDP inválido: {error}")
                    continue

                # -------------------------------------------------
                # PASO 4: ENVIAR LOS DATOS AL SERVIDOR TCP
                # -------------------------------------------------

                # El servidor TCP calcula si hay alarma de temperatura,
                # alarma de batería o funcionamiento normal.
                server_status = self._enviar_tcp(robot_data)

                # Añadimos a la trama el estado calculado por TCP.
                # Si TCP no ha respondido, será SIN_EVALUAR.
                robot_data["server_status"] = server_status

                # -------------------------------------------------
                # PASO 5: PUBLICAR LOS DATOS MEDIANTE MQTT
                # -------------------------------------------------

                # Publicamos la trama completa, incluyendo server_status.
                self._publicar_mqtt(robot_data)

                # -------------------------------------------------
                # PASO 6: ACTUALIZAR LAS VARIABLES MEDIANTE OPC UA
                # -------------------------------------------------

                # Escribimos las variables del robot en el servidor OPC UA.
                self._escribir_opcua(robot_data)

                # -------------------------------------------------
                # PASO 7: ACTUALIZAR EL CONTADOR
                # -------------------------------------------------

                procesados += 1

                print(
                    f"[BRIDGE] Mensaje procesado "
                    f"{procesados}/{self.num_iter if self.num_iter != 0 else '∞'}"
                )

            print("[BRIDGE] Se ha alcanzado el número máximo de mensajes.")

        except KeyboardInterrupt:
            # Permite detener el Bridge con Ctrl+C.
            print("\n[BRIDGE] Deteniendo el servicio...")

        except OSError as error:
            # Por ejemplo, puerto UDP ocupado o error de socket.
            print(f"[BRIDGE] Error de socket: {error}")

        finally:
            # -----------------------------------------------------
            # PASO 8: CERRAR TODOS LOS RECURSOS
            # -----------------------------------------------------

            print("[BRIDGE] Cerrando conexiones...")

            # Cerramos UDP.
            if self.udp_socket is not None:
                self.udp_socket.close()
                self.udp_socket = None

            # Cerramos TCP.
            self._cerrar_tcp()

            # Detenemos el bucle MQTT y desconectamos el cliente.
            if self.mqtt_client is not None:
                try:
                    self.mqtt_client.loop_stop()
                    self.mqtt_client.disconnect()
                except Exception as error:
                    print(f"[BRIDGE] Error cerrando MQTT: {error}")

                self.mqtt_client = None

            # Cerramos OPC UA.
            self._cerrar_opcua()

            print("[BRIDGE] Bridge detenido correctamente.")


# =============================================================
# 7. PROGRAMA PRINCIPAL Y ARGUMENTOS POR CONSOLA
# =============================================================

if __name__ == "__main__":

    # Creamos el analizador de argumentos.
    parser = argparse.ArgumentParser(
        description="Pasarela de integración del robot AGV"
    )

    # Puerto UDP donde escucha el Bridge.
    parser.add_argument(
        "--udp-port",
        type=int,
        default=3000,
        help="Puerto UDP de recepción (por defecto: 3000)"
    )

    # Puerto TCP del servidor de control.
    parser.add_argument(
        "--tcp-port",
        type=int,
        default=5000,
        help="Puerto TCP del servidor (por defecto: 5000)"
    )

    # Puerto del broker MQTT.
    parser.add_argument(
        "--mqtt-port",
        type=int,
        default=1883,
        help="Puerto MQTT (por defecto: 1883)"
    )

    # Puerto del servidor OPC UA.
    parser.add_argument(
        "--opcua-port",
        type=int,
        default=4840,
        help="Puerto OPC UA (por defecto: 4840)"
    )

    # Número de mensajes que se procesarán.
    # El valor 0 significa ejecución indefinida.
    parser.add_argument(
        "--num-iter",
        type=int,
        default=360,
        help="Número de mensajes a procesar; 0 significa infinito"
    )

    # Recuperamos los argumentos introducidos por consola.
    args = parser.parse_args()

    # Comprobamos que el número de iteraciones no sea negativo.
    if args.num_iter < 0:
        parser.error("--num-iter no puede ser negativo")

    # Creamos una instancia de la clase DataGatewayBridge.
    bridge = DataGatewayBridge(
        udp_port=args.udp_port,
        tcp_port=args.tcp_port,
        mqtt_port=args.mqtt_port,
        opcua_port=args.opcua_port,
        num_iter=args.num_iter
    )

    # Iniciamos el Bridge.
    bridge.start_bridge()
<<<<<<< HEAD
    
>>>>>>> 705d383 (Commit only with the class of UDP the var doesn't change there are constants)
=======
    
>>>>>>> 705d383 (Commit only with the class of UDP the var doesn't change there are constants)
