import socket
import json
import time
import random 
import threading
from datetime import datetime
import argparse
import paho.mqtt.client as mqtt #i need to search the correct version for python 3.14
from asyncua.sync import Client   



IP_SERVER_UDP = 3000
TCP_CLIENT = 5000
TCP_DIRECTION = "127.0.0.1"
MQTT_DIRECTION = "127.0.0.1"
MQTT_PORT = 1883
TOPIC_MQTT_PUBLISHER = "planta1/celda1/robots/"
OPCUA_PORT = 4840

class Gateway(threading.Thread):
    def __init__ (self): 
        super().__init__()
        #None value is only Init the var 
        self.udp_mens = None
        self.tcp_ACK_mens = None

        self.tcp_reader = None
        
        self.SEMAPHORE_UDP_MENS = threading.Condition()
        self.SEMAPHORE_ACK = threading.Condition()

    def run(self):
        #here I am going to throw 4 threads
        thread_ServerUDP = threading.Thread(target=self.udp_server_task)
        thread_ClientTCP = threading.Thread(target=self.TCP_client_task)
        thread_MQTT = threading.Thread(target= self.MQTT_publisher_task)

        thread_ServerUDP.start()
        thread_ClientTCP.start()
        thread_MQTT.start()
    

        thread_ServerUDP.join()
        thread_ClientTCP.join()
        thread_MQTT.join()

        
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
        server_udp_socket.bind(self.asign_port_to_send(IP_SERVER_UDP)) #asign port and IP 
        copy_of_udp = 0
        while True:
            UDP_mens, direccion =  server_udp_socket.recvfrom(4096) #udp packet of client 
            #send the client confirm udp 
          
            if(copy_of_udp == UDP_mens.decode()):
                None # the udp conexion have a packet lost
            copy_of_udp = UDP_mens.decode("utf-8")
            #this udp_mens is json 
            with self.SEMAPHORE_UDP_MENS: #possible race condition
                self.udp_mens =  UDP_mens.decode("utf-8") #this global var get the data for UDP 
            #print(UDP_mens)
            #time.sleep(UDP_SERVER_TIMEOUT)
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
        self.tcp_reader = TCP_task_socket.makefile("r", encoding= "utf-8")
        try: 
            TCP_task_socket.connect((TCP_DIRECTION, TCP_CLIENT))
        except socket.error as err:
            print ("NO server man NO NO NO FOUND PLS PAY YOUR LIGHT ")

        while True: 
            with self.SEMAPHORE_UDP_MENS: 
                copy_of_UDP_men = self.udp_mens
            
            if copy_of_UDP_men is not None:
                try: 
                    TCP_task_socket.sendall((copy_of_UDP_men + "\n").encode("utf-8"))
                except ConnectionResetError:
                    time.sleep(0.5)   #this is only for when the server die and the TCP client die because localhost is a good host :D 
                ACK_read = json.loads(self.tcp_reader.readline())
                with self.SEMAPHORE_ACK:
                    self.tcp_ACK_mens = ACK_read
                #print(ACK_read)
            time.sleep(0.5) #PLS NO DELETE  = TCP SERVER DIE due to the buffer reach full capacity and die 
        TCP_task_socket.close()
    """
    MQTT Publisher
    Autor Andreu Lloorens Martínez
    """
    def MQTT_publisher_task(self):
        client = mqtt.Client()
        client.connect(MQTT_DIRECTION,MQTT_PORT)
        while True:
            with self.SEMAPHORE_ACK:
                mqtt_mens = self.tcp_ACK_mens

            if mqtt_mens is not None: 
                client.publish(TOPIC_MQTT_PUBLISHER, json.dumps(mqtt_mens))
                print("HE PUBLICADO ")
            time.sleep(0.5)
        client.disconnect()

    """
    OPC-UA CLient
    Author: Andreu Llorens Martínez 
    """
    def OPC_UA_TASK(self):
        with Client("opc.tcp://127.0.0.1:{OPCUA_PORT}/freeopcua/server/") as client: 
            

if __name__ == "__main__":
    h1 = Gateway()
    h1.start()
    h1.join()