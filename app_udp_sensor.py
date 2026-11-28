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
import argparse

#glob var 
DIRECTION_TO_GATEWAY = None
DIRECTION_TO_IGNITION = None
UDP_AGV_PERIOD = float(0.6)
DELAY_UDP_SEND_MESSAGES = float(0.5)

SIZE_OF_MESSAGE_SERVER_BRIDGE_UDP = 4096
TIME_TO_CHECK_UDP_JSON_LOST = 0.7

#charge var 
AGV_BATTERY_GO_TO_CHARGE = 15.0
CHARGE_POINTS = float(2.0)
CHARGE_BATTERY_PERDIOD = float(1)
LIMIT_BATTERY_TO_RESTART_WORKING = float(95.0)

ITER_PROG_TASK = None


class AGV(threading.Thread):
    def __init__ (self, id, seq, timestamp, pos_x, pos_y, battery, temp_motor, status):
        super().__init__()
        self.id = str(id)
        self.seq = int(seq)
        self.timestamp = str(timestamp)
        self.pos_x = float(pos_x)
        self.pos_y = float(pos_y)
        self.battery = float(battery)
        self.temp_motor = float(temp_motor)
        self.status = str(status)
        self.kill_thread = 0 
        self.semaphore = threading.Condition()
        self.semaphore_battery = threading.Condition()
    def run(self):
        self.udpate_AGV_var_task()
        self.UDP_task() #this is not a thread it can be a thread but is the main thread only 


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
            
            UDP_socket.settimeout(TIME_TO_CHECK_UDP_JSON_LOST)

            for i in  range (ITER_PROG_TASK):
                    with self.semaphore:
                        Message = json.dumps(self.createjson(
                            self.id, self.seq, datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                            self.pos_x, self.pos_y, self.battery, self.temp_motor
                            ,self.status
                        )).encode("utf-8")
                
                    UDP_socket.sendto(Message, server_adress_gateway)
                    UDP_socket.sendto(Message, server_adress_ignition)
                    

                    #this fragment only is for check udp_json_lost to send a json
                    try:
                        data, bridge_udp = UDP_socket.recvfrom(4096)

                    except socket.timeout:
                        print("UDP LOST A PACKAGE, THE BRIDGE DOESN'T READ NOTHING (IS UDP)")
                    except ConnectionResetError: #this exception only is for the python local interpetrer
                        continue



                    time.sleep(DELAY_UDP_SEND_MESSAGES)
            UDP_socket.close()
            self.kill_thread = 1
    
    def update_AGV_var(self):
        while True:
            with self.semaphore: 
                #i need to fix the rest of var seq, and status 
                self.seq = self.seq + 1
                self.timestamp = datetime.now()
                self.battery = max(0.0,  self.battery - 1.0 )
                anterior_x = self.pos_x
                anterior_y = self.pos_y
                self.pos_x = random.randint(-1, 1) + self.pos_x
                self.pos_y = random.randint(-1, 1) + self.pos_y
                
                #check if the pos change 
                if(self.pos_x == anterior_x and self.pos_y == anterior_y):
                    self.status = 'IDLE'
                else:
                    self.status = 'MOVING'

                self.temp_motor = random.randint(30,42)

                I_need_charge = self.battery

                if(I_need_charge < AGV_BATTERY_GO_TO_CHARGE):
                    self.status = 'CHARGING'

            if(I_need_charge < AGV_BATTERY_GO_TO_CHARGE):
                while True:
                    with self.semaphore:
                        if(self.battery >= LIMIT_BATTERY_TO_RESTART_WORKING):
                            break
                        self.battery += CHARGE_POINTS
                    time.sleep(CHARGE_BATTERY_PERDIOD)
            if(self.kill_thread == 0):
                break 
            time.sleep(UDP_AGV_PERIOD)
    
    def udpate_AGV_var_task(self):
        #I throw a thread to update the Agv var while the udp is ON 
        th1 = threading.Thread(target=self.update_AGV_var)
        th1.start()
        



if __name__ == "__main__":

    parser = argparse.ArgumentParser(description="Client UDP")
    parser.add_argument("--port", type=int, default=3000, help="UDP sent to")
    parser.add_argument("--port2", type= int, default= 3001, help= "UDP to ignition")
    parser.add_argument("--num_iter", type=int, default=360, help="Tramas por liente (0 = sin fin)")
    args = parser.parse_args()

    DIRECTION_TO_GATEWAY = args.port
    DIRECTION_TO_IGNITION = args.port2
    ITER_PROG_TASK = args.num_iter
    agv1 = AGV("ROBOT_AGV_01", 1, datetime.now(), 1, 1,100, 35.2, "OFF" )
    
    agv1.start()