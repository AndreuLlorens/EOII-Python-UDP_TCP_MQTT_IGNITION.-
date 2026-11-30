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
DIRECTION_TO_GATEWAY =None
DIRECTION_TO_IGNITION = None
DIRECTION = "127.0.0.1"

UDP_AGV_PERIOD = None
DELAY_UDP_SEND_MESSAGES = None

SIZE_OF_MESSAGE_SERVER_BRIDGE_UDP = 4096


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
        server_addres = (DIRECTION, IP_port)
        return server_addres

    def createjson(self, id,seq,timestamp, pos_x, pos_y, battery, temp_motor,status):
        json_string = {'robot_id': id, 'seq':int(seq), 'timestamp': timestamp,
                                'pos_x': float(pos_x), 'pos_y': float(pos_y), 'battery' : float(battery),
                                'temp_motor' : float(temp_motor), 'status': status
                                }
        return(json_string)
    
    def UDP_task(self):
        #initilatze UDP 
            UDP_socket = self.create_UDP()
            server_adress_gateway = self.asign_port_to_send(DIRECTION_TO_GATEWAY)
            server_adress_ignition = self.asign_port_to_send(DIRECTION_TO_IGNITION)    
            
            
            iter = 0
            while (ITER_PROG_TASK == 0) or (iter < ITER_PROG_TASK): 
                    with self.semaphore:
                        Message = json.dumps(self.createjson(
                            self.id, self.seq + iter, datetime.now().isoformat(timespec="seconds"),
                            self.pos_x, self.pos_y, self.battery, self.temp_motor
                            ,self.status
                        )).encode("utf-8")
                
                    UDP_socket.sendto(Message, server_adress_gateway)
                    if(DIRECTION_TO_IGNITION != 0 ):
                        UDP_socket.sendto(Message, server_adress_ignition)
                    print("Enviando UDP:", Message)
                    iter = iter + 1
                    #this fragment only is for check udp_json_lost to send a json
                    
                    time.sleep(DELAY_UDP_SEND_MESSAGES)
            UDP_socket.close()
            print("FIN DE UDP")
            self.kill_thread = 1
    
    def update_AGV_var(self):
        while True:
            with self.semaphore: 
                #i need to fix the rest of var seq, and status 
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
            if(self.kill_thread == 1):
                break 
            time.sleep(UDP_AGV_PERIOD)
    
    def udpate_AGV_var_task(self):
        #I throw a thread to update the Agv var while the udp is ON 
        th1 = threading.Thread(target=self.update_AGV_var)
        th1.start()
        

def run_udp_sensor(port = 3000, iterations = 360, scada_port= 0, period = 0.5 ):
    global DIRECTION_TO_GATEWAY, DIRECTION_TO_IGNITION, ITER_PROG_TASK, UDP_AGV_PERIOD, DELAY_UDP_SEND_MESSAGES
    DIRECTION_TO_GATEWAY = port
    DIRECTION_TO_IGNITION = scada_port
    ITER_PROG_TASK = iterations
    UDP_AGV_PERIOD = period
    DELAY_UDP_SEND_MESSAGES =period
    agv1 = AGV("ROBOT_AGV_01", 1, datetime.now().isoformat(timespec="seconds"), 1, 1,100, 35.2, "IDLE" )
        
    agv1.start()
    agv1.join()
    
if __name__ == "__main__":

    parser = argparse.ArgumentParser(description="Client UDP")
    parser.add_argument("--port", type=int, default=3000, help="UDP sent to")
    parser.add_argument("--scada-port", type= int, default= 0, help= "UDP to ignition")
    parser.add_argument("--num-iter", type=int, default=360, help="Tramas por liente (0 = sin fin)")
    parser.add_argument("--period", type = float, default= 0.5, help= "Period (Default 0.5)")
    args = parser.parse_args()

    DIRECTION_TO_GATEWAY = args.port
    DIRECTION_TO_IGNITION = args.scada_port
    ITER_PROG_TASK = args.num_iter
    UDP_AGV_PERIOD = args.period
    DELAY_UDP_SEND_MESSAGES =  args.period

    run_udp_sensor(port=args.port, iterations=args.num_iter,scada_port= args.scada_port)