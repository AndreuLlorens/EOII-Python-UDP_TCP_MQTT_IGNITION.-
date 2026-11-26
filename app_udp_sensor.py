"""
This code is for UDP code
Author: Andreu Llorens Martínez
"""

import socket
import json
import time
import random 
import threading
from datetime import datetime # Importamos la libreria datetime para obtener la fecha y hora actual


SEMAPHORE = threading.Condition()

DIRECTION_TO_GATEWAY = 3000
DIRECTION_TO_IGNITION = 3001


DELAY_UDP_SEND_MESSAGES = float(0.5)


#this var only is initializated 
AGV_ID = 0
AGV_SEQ = 0
AGV_POS_X = 0
AGV_POS_Y = 0
AGV_BATTERY = float(0)
AGV_TEMP_MOTOR= 0
AGV_STATUSES = ("MOVING", "IDLE", "CHARGING")
AGV_STATUS = "OFF"


def create_UDP():
    udp_socket = socket.socket(socket.AF_INET,socket.SOCK_DGRAM)
    return(udp_socket)

def asign_port_to_send(IP_port):
    server_addres = ('localhost', IP_port)
    return server_addres

def createjson(id,seq,timestamp, pos_x, pos_y, battery, temp_motor,status):
    #https://stackoverflow.com/questions/42397511/python-how-to-get-json-object-from-a-udp-received-packet 

    json_string = {'robot_id': id, 'seq':int(seq), 'timestamp': timestamp,
                            'pos_x': float(pos_x), 'pos_y': float(pos_y), 'battery' : float(battery),
                            'temp_mottor' : float(temp_motor), 'status': status
                            }
    return(json_string)


def update_AGV_Var():
    global AGV_SEQ, AGV_BATTERY, AGV_POS_X, AGV_POS_Y, AGV_TEMP_MOTOR, AGV_STATUS

    AGV_SEQ += 1
    AGV_BATTERY = max(0.0, AGV_BATTERY - 1.0)
    AGV_POS_X += random.randint(-1, 1)
    AGV_POS_Y += random.randint(-1, 1)
    AGV_TEMP_MOTOR = random.randint(30, 42)
    AGV_STATUS = random.choice(AGV_STATUSES)

    
def init_AGV_var():
    global AGV_ID, AGV_SEQ, AGV_POS_X, AGV_POS_Y, AGV_BATTERY, AGV_TEMP_MOTOR, AGV_STATUS

    AGV_ID = "ROBOT_AGV_01"
    AGV_SEQ = 1
    AGV_POS_X = random.randint(1, 3)
    AGV_POS_Y = random.randint(1, 3)
    AGV_BATTERY = 100.0
    AGV_TEMP_MOTOR = random.randint(30, 37)
    AGV_STATUS = 'OFF'


def send_UDP_task():
    #initilatze UDP 
    UDP_socket = create_UDP()
    server_adress_gateway = asign_port_to_send(DIRECTION_TO_GATEWAY)
    server_adress_ignition = asign_port_to_send(DIRECTION_TO_IGNITION)    

    while True:
        with SEMAPHORE: 
            Message = json.dumps(createjson(
                AGV_ID, AGV_SEQ, datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                AGV_POS_X, AGV_POS_Y, AGV_BATTERY, AGV_TEMP_MOTOR, AGV_STATUS
            )).encode("utf-8")
    
        UDP_socket.sendto(Message, server_adress_gateway)
        UDP_socket.sendto(Message, server_adress_ignition)


        time.sleep(DELAY_UDP_SEND_MESSAGES)
    udp_socket.close()


def update_AGV_var():
    init_AGV_var()
    while True:
        with SEMAPHORE: 
            if(AGV_BATTERY <= 0):
                while(AGV_BATTERY < 100):
                    AGV_BATTERY = AGV_BATTERY + 1
            else:
                update_AGV_var()


def main():

    t1 = threading.Thread(target=send_UDP_task)
    t2 = threading.Thread(target=update_AGV_var)

    t1.start()
    t2.start()



main()



