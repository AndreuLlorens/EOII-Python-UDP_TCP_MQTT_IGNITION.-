import socket
import json
import time
import random 
import threading
from datetime import datetime


"""
UDP Server 
Author: Andreu Llorens Martínez 
"""

MEN_UDP_CLIENT = None
SEMAPHORE_FOR_MEN_UDP = threading.Condition()
IP_SERVER_UDP = 3000

UDP_SERVER_TIMEOUT = float(0.5)

def create_udp_socket():
    udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    return udp_socket

def asign_port_to_send(IP_port):
    server_addres = ('localhost', IP_port)
    return server_addres
def json_data_separate(json_package):

    data = json.dumps(json_package)
    return data    

def udp_server_task():
    server_udp_socket = create_udp_socket() #create the udp sock
    server_udp_socket.bind(asign_port_to_send(IP_SERVER_UDP)) #asign port and IP 
    copy_of_udp = 0
    while True:
        udp_mens,client =  server_udp_socket.recvfrom(4096) #udp packet of client 
        #send the client confirm udp 
        if(copy_of_udp == udp_mens.decode()):
            None # the udp conexion have a packet lost
        else:
            server_udp_socket.sendto("OK".encode(), client) #NO packet lost 
        copy_of_udp = udp_mens
        #this udp_mens is json 
        with SEMAPHORE_FOR_MEN_UDP: #possible race condition
            MEN_UDP_CLIENT = json_data_separate(udp_mens.decode()) #this global var get the data for UDP 
        time.sleep(UDP_SERVER_TIMEOUT)
    server_udp_socket.close()
"""
TCP client
Author: Andreu Llorens Martínez 
"""
TCP_DIRECTION = "127.0.0.1"
TCP_PORT = 5000
TCP_CLIENT_TIMEOUT = float(0.5)
def create_TCP_socket():
    tcp_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    return tcp_socket

def TCP_client_task():
    TCP_task_socket = create_TCP_socket()
    try: 
        TCP_task_socket.connect((TCP_DIRECTION, TCP_PORT))
    except socket.error as err:
        print (f"NO server man NO NO NO FOUND PLS PAY YOUR LIGHT ")

    while True: 
        with SEMAPHORE_FOR_MEN_UDP: 
            copy_of_UDP_men = MEN_UDP_CLIENT

        if copy_of_UDP_men is not None:
            TCP_task_socket.sendall((copy_of_UDP_men + "\n").encode("utf-8"))

        time.sleep(TCP_CLIENT_TIMEOUT)
    TCP_task_socket.close()

"""
"""
if __name__ == "__main__":
    UDP_task = threading.Thread(target= udp_server_task)
    TCP_client = threading.Thread(target=TCP_client_task)
    UDP_task.start()
    #TCP_client.start()
    UDP_task.join()
    #TCP_client.join()