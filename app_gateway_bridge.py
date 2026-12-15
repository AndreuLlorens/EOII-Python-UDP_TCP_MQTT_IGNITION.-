"""
py -3.14 app_gateway_bridge.py --udp-port 3000 --tcp-port 5000 --num-iter 0
"""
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
        #sockets var
        self.socket_UDP = None 
        self.socket_TCP = None
        self.ultimo_val_seq = None
        #MQTT var
        self.MQTT_var = None
        self.last_seq = None
        #opcUA vars 
        self.opcua_client = None
        self.idx_opcua = None
        self.raiz_opcua = None 
        self.last_seqOPCUA = None

    def init_sockets_and_communications(self):
        self.socket_UDP = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket_UDP.bind(self.asign_port_to_send(self.udp_port)) #asign port and IP
        try: 
            self.socket_TCP = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.socket_TCP.connect((TCP_DIRECTION, self.tcp_port))
            self.tcp_reader = self.socket_TCP.makefile("r", encoding= "utf-8")
        except socket.error as err:
            print("TCP fail {self.tcp_port}: {err}")
            self.socket_TCP = None
            self.tcp_reader = None
        try:
            self.MQTT_var = mqtt.Client()
            self.MQTT_var.connect(MQTT_DIRECTION, self.mqtt_port)
            self.MQTT_var.loop_start()
        except OSError as err:
            print("MQTT fail {self.mqtt_port}: {err}") 
            
        try:
            url = f"opc.tcp://127.0.0.1:{self.opcua_port}/freeopcua/server/"
            self.opcua_client = Client(url, timeout=2)
            self.opcua_client.connect()
            self.idx_opcua = self.opcua_client.get_namespace_index("urn:freeopcua:python:server")
            self.raiz_opcua = self.opcua_client.nodes.root
        except Exception as err: 
            print("OPCUA FAIL {self.opcua_port} : {err}")
            self.opcua_client = None
            self.idx_opcua = None
            self.raiz_opcua = None

        


    def start_bridge(self):
        start_count = 0 
        self.init_sockets_and_communications()
        while (self.num_iter == 0) or (start_count < self.num_iter):
            self.udp_server_task()
            self.TCP_client_task()
            self.MQTT_publisher_task()
            self.OPC_UA_TASK()
            start_count = start_count + 1 
        if self.socket_UDP is not None:
            self.socket_UDP.close()

        if self.socket_TCP is not None:
            self.socket_TCP.close()

        if self.MQTT_var is not None:
            self.MQTT_var.disconnect()
            self.MQTT_var.loop_stop()

        if self.opcua_client is not None:
            self.opcua_client.disconnect()

    def run(self):
        self.start_bridge()
    """
    UDP Serer Task
    Author Andreu LLorens Martínez 
    """
    def asign_port_to_send(self, IP_port):
        server_addres = ('127.0.0.1', IP_port)
        return server_addres
    
    def json_data_separate(self, json_package):
        data = json.dumps(json_package)
        return data    

    def udp_server_task(self):
        try: 
            UDP_mens, direccion =  self.socket_UDP.recvfrom(4096) #udp packet of client 
        except Exception:
            print("UDP LOST BUT IS UDP.")
            self.udp_mens = None
            return
        #this udp_mens is json 
        print("Reading UDP")
        self.udp_mens =  UDP_mens.decode("utf-8") #this global var get the data for UDP 
    """
    TCP Client/Server Task
    Author Andreu LLorens Martínez 
    """
    def TCP_client_task(self):
        copy_of_UDP_men = self.udp_mens
        if copy_of_UDP_men is not None:
            try:
                trama = json.loads(copy_of_UDP_men)
            except ValueError as err:
                print("Error en json", {err})
                self.tcp_ACK_mens = None
                return
            if(trama.get("seq") == self.ultimo_val_seq):
                print("SAME SEQ ")
                self.tcp_ACK_mens = None
                return
            #rep seq 
            else:
                self.ultimo_val_seq = trama.get("seq")
                server_status = "SIN_EVALUAR"
                try:
                    if self.tcp_reader is None:
                        raise OSError("No TCP conexion")
                    self.socket_TCP.sendall((copy_of_UDP_men + "\n").encode("utf-8"))
                    ACK_read = json.loads(self.tcp_reader.readline())
                    if (ACK_read.get("status") == "ACK"):
                        server_status = ACK_read["server_status"]
                
                except(OSError, ValueError) as err:
                    print("Fail in tcp ", {err})
                trama["server_status"] = server_status
                self.tcp_ACK_mens = trama
        
    """
    MQTT Publisher
    Autor Andreu Lloorens Martínez
    """
    def MQTT_publisher_task(self):
        mqtt_mens = self.tcp_ACK_mens
        #I NEED TO PUBLISH THE ACK 
        if (mqtt_mens is not None) and (mqtt_mens["seq"] !=  self.last_seq): 
            self.MQTT_var.publish(TOPIC_MQTT_PUBLISHER, json.dumps(mqtt_mens))
            self.last_seq = mqtt_mens["seq"]
    """
    OPC-UA CLient
    Author: Andreu Llorens Martínez 
    """
    def OPC_UA_TASK(self):
        try:
                ruta = ["0:Objects", f"{self.idx_opcua}:Robot1"]
                bat   = self.raiz_opcua.get_child(ruta + [f"{self.idx_opcua}:Bateria"])
                temp  = self.raiz_opcua.get_child(ruta + [f"{self.idx_opcua}:TempMotor"])
                pos_x = self.raiz_opcua.get_child(ruta + [f"{self.idx_opcua}:R1Pos_x"])
                pos_y = self.raiz_opcua.get_child(ruta + [f"{self.idx_opcua}:R1Pos_y"])
                state = self.raiz_opcua.get_child(ruta + [f"{self.idx_opcua}:Estado"])
                data = self.tcp_ACK_mens        # ya es un diccionario
                if data is not None and data["seq"] != self.last_seqOPCUA:
                    pos_x.write_value(float(data["pos_x"]))
                    pos_y.write_value(float(data["pos_y"]))
                    bat.write_value(float(data["battery"]))
                    temp.write_value(float(data["temp_motor"]))
                    state.write_value(str(data["server_status"]))
                    self.last_seqOPCUA = data["seq"]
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