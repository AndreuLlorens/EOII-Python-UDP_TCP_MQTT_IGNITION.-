
import argparse
import random
import time

from asyncua.sync import Client


# ============================================================
# CONFIGURACION
# ============================================================

SERVER_URL = "opc.tcp://127.0.0.1:{port}/freeopcua/server/"
NAMESPACE_URI = "urn:freeopcua:python:server"

CYCLE_TIME = 0.5


# ============================================================
# TEMPERATURA AMBIENTE SIMULADA
# ============================================================

def generate_ambient_temperature(previous_temperature):
    """
    Genera una temperatura ambiente simulada.

    La temperatura varia ligeramente respecto al ciclo anterior.
    """

    variation = random.uniform(-0.2, 0.2)

    temperature = previous_temperature + variation

    # Limitar la temperatura a valores razonables
    temperature = max(15.0, min(30.0, temperature))

    return round(temperature, 2)


# ============================================================
# CLIENTE OPC UA
# ============================================================

def run_opcua_client(port=4840, num_iter=360):

    endpoint = SERVER_URL.format(port=port)

    states = []
    previous_state = None

    # Temperatura ambiente inicial
    ambient_temperature = 20.0

    client = Client(endpoint)
    connected = False

    try:

        # ----------------------------------------------------
        # CONEXION AL SERVIDOR
        # ----------------------------------------------------

        client.connect()
        connected = True

        print("\n========================================")
        print("       CLIENTE OPC UA CONECTADO")
        print("========================================")
        print(f"Servidor: {endpoint}\n")

        # ----------------------------------------------------
        # OBTENER INDICE DEL NAMESPACE
        # ----------------------------------------------------

        namespace_index = client.get_namespace_index(
            NAMESPACE_URI
        )

        print(f"Namespace index: {namespace_index}")

        # ----------------------------------------------------
        # LOCALIZAR LOS NODOS OPC UA
        # ----------------------------------------------------

        objects = client.nodes.objects

        # Objeto PlantaIndustrial
        planta = objects.get_child([
            f"{namespace_index}:PlantaIndustrial"
        ])

        # Variable Temperatura ambiente
        node_ambient_temperature = planta.get_child([
            f"{namespace_index}:Temperatura"
        ])

        # Objeto Robot1
        robot = objects.get_child([
            f"{namespace_index}:Robot1"
        ])

        # Variables del robot
        node_pos_x = robot.get_child([
            f"{namespace_index}:R1Pos_x"
        ])

        node_pos_y = robot.get_child([
            f"{namespace_index}:R1Pos_y"
        ])

        node_battery = robot.get_child([
            f"{namespace_index}:Bateria"
        ])

        node_motor_temperature = robot.get_child([
            f"{namespace_index}:TempMotor"
        ])

        node_state = robot.get_child([
            f"{namespace_index}:Estado"
        ])

        print("Nodos OPC UA localizados correctamente.\n")

        # ----------------------------------------------------
        # CICLO PRINCIPAL
        # ----------------------------------------------------

        iteration = 0

        while num_iter == 0 or iteration < num_iter:

            iteration += 1

            # -----------------------------------------------
            # 1. GENERAR Y ESCRIBIR TEMPERATURA AMBIENTE
            # -----------------------------------------------

            ambient_temperature = generate_ambient_temperature(
                ambient_temperature
            )

            node_ambient_temperature.set_value(
                ambient_temperature
            )

            # -----------------------------------------------
            # 2. LEER VARIABLES DEL ROBOT
            # -----------------------------------------------

            pos_x = node_pos_x.get_value()
            pos_y = node_pos_y.get_value()
            battery = node_battery.get_value()
            motor_temperature = node_motor_temperature.get_value()
            state = node_state.get_value()

            # Guardar estado leído
            states.append(state)

            # -----------------------------------------------
            # 3. DETECTAR ALARMAS
            # -----------------------------------------------

            is_alarm = (
                isinstance(state, str)
                and state.startswith("ALARM_")
            )

            alarm_label = "[ALARMA] " if is_alarm else ""

            # -----------------------------------------------
            # 4. MOSTRAR INFORMACION
            # -----------------------------------------------

            print(
                f"{alarm_label}"
                f"[Ciclo {iteration}] "
                f"Posición: ({pos_x:.2f}, {pos_y:.2f}) m | "
                f"Batería: {battery:.1f} % | "
                f"TempMotor: {motor_temperature:.1f} °C | "
                f"Estado: {state} | "
                f"TempAmbiente: {ambient_temperature:.2f} °C"
            )

            # -----------------------------------------------
            # 5. DETECTAR CAMBIOS DE ESTADO
            # -----------------------------------------------

            if previous_state is not None:

                if state != previous_state:

                    print(
                        f"[CAMBIO DE ESTADO] "
                        f"Robot1: {previous_state} -> {state}"
                    )

            previous_state = state

            # -----------------------------------------------
            # 6. ESPERAR AL SIGUIENTE CICLO
            # -----------------------------------------------

            if num_iter == 0 or iteration < num_iter:

                time.sleep(CYCLE_TIME)

        print("\n========================================")
        print("       CLIENTE OPC UA FINALIZADO")
        print("========================================")

    except KeyboardInterrupt:

        print("\n\n[INFO] Cliente detenido manualmente.")

    finally:

        # ----------------------------------------------------
        # CERRAR CONEXION DE FORMA SEGURA
        # ----------------------------------------------------

        if connected:

            try:
                client.disconnect()
                print("[INFO] Conexión OPC UA cerrada.")

            except Exception as error:
                print(
                    f"[ERROR] No se pudo cerrar la conexión: {error}"
                )

    # --------------------------------------------------------
    # RESUMEN FINAL
    # --------------------------------------------------------

    print("\n========================================")
    print("             RESUMEN")
    print("========================================")
    print(f"Ciclos ejecutados: {len(states)}")
    print(f"Estados registrados: {len(states)}")

    return states


# ============================================================
# EJECUCION DESDE TERMINAL
# ============================================================

if __name__ == "__main__":

    parser = argparse.ArgumentParser(
        description="Cliente OPC UA (EOII)"
    )

    parser.add_argument(
        "--port",
        type=int,
        default=4840,
        help="Puerto del servidor OPC UA"
    )

    parser.add_argument(
        "--num-iter",
        type=int,
        default=360,
        help="Numero de ciclos (0 = ejecucion infinita)"
    )

    args = parser.parse_args()

    run_opcua_client(
        port=args.port,
        num_iter=args.num_iter
    )
