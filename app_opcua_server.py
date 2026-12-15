"""
py -3.14 app_opcua_server.py --port 4840 --runtime 0
"""
import argparse
import time

from asyncua.sync import Server


# ============================================================
# CONFIGURACION
# ============================================================

SERVER_URL = "opc.tcp://127.0.0.1:{port}/freeopcua/server/"
NAMESPACE_URI = "urn:freeopcua:python:server"


# ============================================================
# SERVIDOR OPC UA
# ============================================================

def run_opcua_server(port=4840, runtime_sec=0):

    endpoint = SERVER_URL.format(port=port)

    server = Server()
    started = False

    try:

        # ----------------------------------------------------
        # 1. CONFIGURAR EL SERVIDOR
        # ----------------------------------------------------

        server.set_endpoint(endpoint)

        namespace_index = server.register_namespace(NAMESPACE_URI)

        print("\n========================================")
        print("       CONFIGURACION SERVIDOR OPC UA")
        print("========================================")
        print(f"Endpoint: {endpoint}")
        print(f"Namespace URI: {NAMESPACE_URI}")
        print(f"Namespace index: {namespace_index}")

        # ----------------------------------------------------
        # 2. CREAR EL ESPACIO DE DIRECCIONES
        # ----------------------------------------------------

        objects = server.nodes.objects

        # Objeto PlantaIndustrial
        planta = objects.add_object(namespace_index, "PlantaIndustrial")

        # Variable Temperatura ambiente
        node_ambient_temperature = planta.add_variable(namespace_index, "Temperatura", 20.0)

        # Objeto Robot1
        robot = objects.add_object(namespace_index, "Robot1")

        # Variables del robot
        node_pos_x = robot.add_variable(namespace_index, "R1Pos_x", 0.0)
        node_pos_y = robot.add_variable(namespace_index, "R1Pos_y", 0.0)
        node_battery = robot.add_variable(namespace_index, "Bateria", 100.0)
        node_motor_temperature = robot.add_variable(namespace_index, "TempMotor", 0.0)
        node_state = robot.add_variable(namespace_index, "Estado", "SIN_DATOS")

        # ----------------------------------------------------
        # 3. PERMITIR LA ESCRITURA EN TODAS LAS VARIABLES
        # ----------------------------------------------------

        node_ambient_temperature.set_writable()

        node_pos_x.set_writable()
        node_pos_y.set_writable()
        node_battery.set_writable()
        node_motor_temperature.set_writable()
        node_state.set_writable()

        print("\nEspacio de direcciones creado correctamente.")
        print("Todas las variables permiten lectura y escritura.")

        # ----------------------------------------------------
        # 4. INICIAR EL SERVIDOR
        # ----------------------------------------------------

        server.start()
        started = True

        print("\n========================================")
        print("          SERVIDOR OPC UA ACTIVO")
        print("========================================")
        print(f"Escuchando en: {endpoint}")
        print("Esperando conexiones de clientes...")

        # ----------------------------------------------------
        # 5. MANTENER EL SERVIDOR ACTIVO
        # ----------------------------------------------------

        if runtime_sec == 0:
            print("Tiempo de ejecución: indefinido (Ctrl+C para detener)")
            while True:
                time.sleep(1)

        else:
            print(f"Tiempo de ejecución: {runtime_sec} segundos")
            time.sleep(runtime_sec)

    except KeyboardInterrupt:
        print("\n[INFO] Servidor detenido manualmente.")

    finally:

        # ----------------------------------------------------
        # 6. DETENER EL SERVIDOR
        # ----------------------------------------------------

        if started:
            server.stop()
            print("[INFO] Servidor OPC UA detenido correctamente.")


# ============================================================
# EJECUCION DESDE TERMINAL
# ============================================================

if __name__ == "__main__":

    parser = argparse.ArgumentParser(description="Servidor OPC UA (EOII)")

    parser.add_argument("--port", type=int, default=4840, help="Puerto del servidor OPC UA")
    parser.add_argument("--runtime", type=int, default=0, help="Tiempo de ejecución en segundos (0 = indefinido)")

    args = parser.parse_args()

    if args.port < 1 or args.port > 65535:
        parser.error("--port debe estar entre 1 y 65535")

    if args.runtime < 0:
        parser.error("--runtime no puede ser negativo")

    run_opcua_server(port=args.port, runtime_sec=args.runtime)
