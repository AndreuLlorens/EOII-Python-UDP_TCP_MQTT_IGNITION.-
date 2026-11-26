"""
This code is for UDP code
Author: Andreu Llorens Martínez
"""
import socket
import json
import time
import random 
import threading
from datetime import datetime

#glob var 
DIRECTION_TO_GATEWAY = 3000
DIRECTION_TO_IGNITION = 3001
DELAY_UDP_SEND_MESSAGES = float(0.5)


class AGV(threading.Thread):
    def __init__ (self, id, seq, timestamp, pos_x, pos_y, battery, temp_motor, status):
        super().__init__()
        self.id = str(id)
        self.seq = str(seq)
        self.timestamp = str(timestamp)
        self.pos_x = float(pos_x)
        self.pos_y = float(pos_y)
        self.battery = float(battery)
        self.temp_motor = float(temp_motor)
        self.status = str(status)
        
    
    def run(self):
        self.UDP_task()


    def create_UDP(self):
        udp_socket = socket.socket(socket.AF_INET,socket.SOCK_DGRAM)
        return(udp_socket)

    def asign_port_to_send(self, IP_port):
        server_addres = ('localhost', IP_port)
        return server_addres

    def createjson(self, id,seq,timestamp, pos_x, pos_y, battery, temp_motor,status):
        json_string = {'robot_id': id, 'seq':int(seq), 'timestamp': timestamp,
                                'pos_x': float(pos_x), 'pos_y': float(pos_y), 'battery' : float(battery),
                                'temp_mottor' : float(temp_motor), 'status': status
                                }
        return(json_string)
    
    def UDP_task(self):
        #initilatze UDP 
            UDP_socket = self.create_UDP()
            server_adress_gateway = self.asign_port_to_send(DIRECTION_TO_GATEWAY)
            server_adress_ignition = self.asign_port_to_send(DIRECTION_TO_IGNITION)    
        
            while True:
                    Message = json.dumps(self.createjson(
                        self.id, self.seq, datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                        self.pos_x, self.pos_y, self.battery, self.temp_motor
                        ,self.status
                    )).encode("utf-8")
            
                    UDP_socket.sendto(Message, server_adress_gateway)
                    UDP_socket.sendto(Message, server_adress_ignition)
                    
                    time.sleep(DELAY_UDP_SEND_MESSAGES)
            UDP_socket.close()



if __name__ == "__main__":
    agv1 = AGV("ROBOT_AGV_01", 1, datetime.now(), 1, 1,100, 35.2, "OFF" )
    agv1.start()