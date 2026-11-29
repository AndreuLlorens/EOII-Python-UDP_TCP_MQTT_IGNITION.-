import socket
import json
import time
import threading
import argparse
import paho.mqtt.client as mqtt #i need to search the correct version for python 3.14
from asyncua.sync import Client   

TCP_DIRECTION = "127.0.0.1"
MQTT_DIRECTION = "127.0.0.1"
TOPIC_MQTT_PUBLISHER = "planta1/celda1/robots/telemetria"

class DataGatewayBridge(threading.Thread):
    def __init__ (self, udp_port=3000, tcp_port=5000,  num_iter=360,mqtt_port=1883, opcua_port=4840): 
        super().__init__( )
        self.udp_port = udp_port
        self.tcp_port = tcp_port
        self.mqtt_port = mqtt_port
        self.opcua_port = opcua_port
        self.num_iter = num_iter
        #None value is only Init the var 
        self.udp_mens = None
        self.tcp_ACK_mens = None

        self.tcp_reader = None
        
        self.SEMAPHORE_UDP_MENS = threading.Condition()
        self.SEMAPHORE_ACK = threading.Condition()

    def start_bridge(self):
        thread_ServerUDP = threading.Thread(target=self.udp_server_task)
        thread_ClientTCP = threading.Thread(target=self.TCP_client_task)
        thread_MQTT      = threading.Thread(target=self.MQTT_publisher_task)
        thread_OPCUA     = threading.Thread(target=self.OPC_UA_TASK)

        hilos = [thread_ServerUDP, thread_ClientTCP, thread_MQTT ,thread_OPCUA]
        for h in hilos:
            h.start()
        for h in hilos:
            h.join()
    def run(self):
        self.start_bridge()

    """
    UDP Serer Task
    Author Andreu LLorens Martínez 
    """
    def create_udp_socket(self):
        udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        return udp_socket
    
    def asign_port_to_send(self, IP_port):
        server_addres = ('127.0.0.1', IP_port)
        return server_addres
    
    def json_data_separate(self, json_package):
        data = json.dumps(json_package)
        return data    

    def udp_server_task(self):
        server_udp_socket = self.create_udp_socket() #create the udp sock
        server_udp_socket.bind(self.asign_port_to_send(self.udp_port)) #asign port and IP 
        copy_of_udp = 0
        count_udp = 0
        while (self.num_iter == 0) or (count_udp < self.num_iter):
            UDP_mens, direccion =  server_udp_socket.recvfrom(4096) #udp packet of client 
            copy_of_udp = UDP_mens.decode("utf-8")
            #this udp_mens is json 
            with self.SEMAPHORE_UDP_MENS: #possible race condition
                self.udp_mens =  UDP_mens.decode("utf-8") #this global var get the data for UDP 
            #print(UDP_mens)
            count_udp = count_udp + 1
            time.sleep(0.05)
        server_udp_socket.close()
    """
    TCP Client/Server Task
    Author Andreu LLorens Martínez 
    """
    def create_TCP_socket(self):
        tcp_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        return tcp_socket

    def TCP_client_task(self):
        TCP_task_socket = self.create_TCP_socket()
        try: 
            TCP_task_socket.connect((TCP_DIRECTION, self.tcp_port))
            self.tcp_reader = TCP_task_socket.makefile("r", encoding= "utf-8")
        except socket.error as err:
            print ("NO server man NO NO NO FOUND PLS PAY YOUR LIGHT ")
        count_tcp = 0
        ultimo_val_seq = None
        while (self.num_iter == 0) or (count_tcp < self.num_iter): 
            with self.SEMAPHORE_UDP_MENS: 
                copy_of_UDP_men = self.udp_mens

            if copy_of_UDP_men is not None:
                try:
                    trama = json.loads(copy_of_UDP_men)
                except ValueError as err:
                    print("Error en json", {err})
                if(trama.get("seq") == ultimo_val_seq):
                    time.sleep(0.1)
                    continue # do other iter
                ultimo_val_seq = trama.get("seq")
                server_status = "SIN_EVALUAR"
                try:
                    if self.tcp_reader is None:
                        raise OSError("No TCP conexion")
                    TCP_task_socket.sendall((copy_of_UDP_men + "\n").encode("utf-8"))
                    ACK_read = json.loads(self.tcp_reader.readline())
                    if (ACK_read.get("status") == "ACK"):
                        server_status = ACK_read["server_status"]
                
                except(OSError, ValueError) as err:
                    print("Fail in tcp ", {err})

                trama["server_status"] = server_status
                with self.SEMAPHORE_ACK:
                    self.tcp_ACK_mens = trama
                count_tcp = count_tcp + 1
            time.sleep(0.05) #PLS NO DELETE  = TCP SERVER DIE due to the buffer reach full capacity and die 
        TCP_task_socket.close()
    """
    MQTT Publisher
    Autor Andreu Lloorens Martínez
    """
    def MQTT_publisher_task(self):
        client = mqtt.Client()
        mqtt_count = 0
        last_seq = None
        try:
            client.connect(MQTT_DIRECTION, self.mqtt_port)
            client.loop_start()
        except OSError as err:
            print("MQTT fial ")
        while (self.num_iter == 0) or (mqtt_count < self.num_iter):
            with self.SEMAPHORE_ACK:
                mqtt_mens = self.tcp_ACK_mens
            #I NEED TO PUBLISH THE ACK 
            if (mqtt_mens is not None) and (mqtt_mens["seq"] != last_seq): 
                client.publish(TOPIC_MQTT_PUBLISHER, json.dumps(mqtt_mens))
                last_seq = mqtt_mens["seq"]
                mqtt_count = mqtt_count + 1
            time.sleep(0.05)
        client.disconnect()
        client.loop_stop()

    """
    OPC-UA CLient
    Author: Andreu Llorens Martínez 
    """
    def OPC_UA_TASK(self):
        url = f"opc.tcp://127.0.0.1:{self.opcua_port}/freeopcua/server/"
        try:
            with Client(url, timeout=2) as client:
                idx = client.get_namespace_index("urn:freeopcua:python:server")
                raiz = client.nodes.root
                ruta = ["0:Objects", f"{idx}:Robot1"]
                pos_x = raiz.get_child(ruta + [f"{idx}:R1Pos_x"])
                pos_y = raiz.get_child(ruta + [f"{idx}:R1Pos_y"])
                bat   = raiz.get_child(ruta + [f"{idx}:Bateria"])
                temp  = raiz.get_child(ruta + [f"{idx}:TempMotor"])
                state = raiz.get_child(ruta + [f"{idx}:Estado"])

                opc_count = 0
                last_seq = None
                while (self.num_iter == 0) or (opc_count < self.num_iter):
                    with self.SEMAPHORE_ACK:
                        data = self.tcp_ACK_mens        # ya es un diccionario

                    if data is not None and data["seq"] != last_seq:
                        pos_x.write_value(float(data["pos_x"]))
                        pos_y.write_value(float(data["pos_y"]))
                        bat.write_value(float(data["battery"]))
                        temp.write_value(float(data["temp_motor"]))
                        state.write_value(str(data["server_status"]))
                        last_seq = data["seq"]
                        opc_count = opc_count + 1
                    time.sleep(0.05)
        except Exception as err:
            print(f"[BRIDGE] Fallo OPC UA: {err}")


if __name__ == "__main__":

    parser = argparse.ArgumentParser(description="Pasarela de integración (EOII)")
    parser.add_argument("--udp-port", type=int, default=3000)
    parser.add_argument("--tcp-port", type=int, default=5000)
    parser.add_argument("--mqtt-port", type=int, default=1883)
    parser.add_argument("--opcua-port", type=int, default=4840)
    parser.add_argument("--num-iter", type=int, default=360, help="Datagramas a procesar (0 = sin fin)")
    args = parser.parse_args()

    h1 = DataGatewayBridge(args.udp_port, args.tcp_port, args.num_iter,  args.mqtt_port, args.opcua_port)
    h1.start()
    h1.join()