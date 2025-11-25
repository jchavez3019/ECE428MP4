import threading
import datetime
import subprocess
import socket
import sys
import random
import json
import os
import time
from random import seed
from random import gauss
import csv
import shutil
import importlib
import re
# include the directories where the maple and juice scripts are contained so that they can be imported when needed
sys.path.insert(0, '/home/jorgejc2/MPs/ece428mp4/MapleScripts/')
sys.path.insert(0, '/home/jorgejc2/MPs/ece428mp4/JuiceScripts/')
# seed random number generator
seed(1)
from pathlib import Path
from collections import Counter, deque, defaultdict
sys.path.insert(0, '../server')
from server import FailDetector

#########hard code area
server_nums = [i for i in range(1, 11)]
host_name = 'fa23-cs425-89{}.cs.illinois.edu'
machine_2_ip = {i: 'fa23-cs425-89{}.cs.illinois.edu'.format('0'+str(i)) for i in range(1, 10)}  #host domain names of machnine 1~9
machine_2_ip[10] = 'fa23-cs425-8910.cs.illinois.edu'                                            #host domain name of machine 10
msg_format = 'utf-8'                #data encoding format of socket programming
filelocation_list = {} # sdfs_filename: [ips which have this file]
host_domain_name = socket.gethostname() 
machine_id = int(host_domain_name[13:15])
file_sender_port = 5007
file_reciever_port = 5008
file_leader_port = 5009
file_sockets = {}
leader_queue = list()
schedule_counter = defaultdict(lambda : [0,0,0,0]) # schedule_counter = {'sdfsfilename':[R_count, W_count, R_pre, W_pre]}
mp3_log_path = '/home/jorgejc2/MP3_log'
get_ack = defaultdict(list) # JC need to add this functionality; need all get acks for reading a directory
put_ack = defaultdict(list)
delete_ack = defaultdict(list)
curr_maple_juice = {} # JC holds information about the maple/juice task that is currently running
maple_temp_directory = '/home/jorgejc2/MPs/ece428mp4/maple_temp/'
juice_temp_directory = '/home/jorgejc2/MPs/ece428mp4/juice_temp/'
""" curr_maple_juice format
 {
    'op' = maple/juice,
    'phase': 1/2/3, # 1 = currently getting all files, 2 = currently partitioning and sending out jobs, 3 wrap up job
    'task_id': num # this is the task_id from the first maple message that started this process
    'phase_task_id': phase_task_id # this is the sub task that is currently running for a given phase

    # rest of arguments needed if maple/juice needs to be restarted
    # maple arguments
    'sdfs_file_name_prefix': sdfs_file_name_prefix
    'sfds_directory': sfds_directory
    'exe': exe_name,
    'num': num_maples

    # juice arguments
    'sdfs_filename_prefix': sdfs_filename_prefix,
    'exe': exe_name,
    'num': num_juices,
    'delete_input': 0/1,
    'dest_filename': sdfs_dest_filename
 }
"""
#########

fail_detector = FailDetector()

class logging():
    def __init__(self):
        with open(mp3_log_path, 'w+') as fd:
            #create an empty log file
            pass
    def info(self, log):
        print("[LOGGING INFO {}]: ".format(datetime.datetime.now()), log)
    def debug(self, log):
        print("[LOGGING DEBUG {}]: ".format(datetime.datetime.now()), log)
    def error(self, log):
        _, _, exc_tb = sys.exc_info()
        print("[LOGGING ERROR {}, in line {}]: ".format(datetime.datetime.now(), exc_tb.tb_lineno), log)
    def writelog(self, log, stdout=True):
        if stdout:
            print("[LOGGING WRITE {}]: {}".format(datetime.datetime.now(), log))
        with open(mp3_log_path, 'a+') as fd:
            print("[LOGGING WRITE {}]: {}".format(datetime.datetime.now(), log), file = fd)
        #self.fd.write(log)

logger = logging()
SUCCESS = True
FAILURE = False

def send_packet(dest, http_packet, port, request_type = None):
    """
        This function sends the http_packet to the destinations
    """
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)         
        sock.connect((dest, port))
        sock.send(http_packet)
        sock.close()
        # print(f"Send_Packet success from {str(host_domain_name)} to {str(dest)}")
        return True
   
    except Exception as e:
        print(f"Connection Error while {request_type} at {str(dest)}, {str(e)}")
        return False


def send(http_packet, request_type, to_leader, replica_ips=None):

    """
        This function handles sends based on different request types/number of destinations
    """
    pre_http_packet = http_packet.copy() # the http packet before it is encoded
    http_packet = json.dumps(http_packet)
    http_packet = http_packet.encode(msg_format)

    if not to_leader:

        if request_type in ['put', 'delete', 'append', 'maple', 'juice']:
            for dest in replica_ips:
                send_packet(dest, http_packet, file_reciever_port, request_type)

        elif request_type == 'rereplicate':
            for dest in replica_ips:
                return send_packet(dest, http_packet, file_reciever_port, request_type)
        
        elif request_type in ['get', 'finish_ack']:
            if 'get_all' in pre_http_packet:
                for dest in replica_ips:
                    send_packet(dest, http_packet, file_reciever_port, request_type)
            else:
                # only need to fetch first one
                send_packet(replica_ips[0], http_packet, file_reciever_port, request_type)
        
        # request_type == 'update'
        elif request_type == 'update':
            for dest in dict(fail_detector.membership_list).keys():
                if dest != host_domain_name:
                    send_packet(dest, http_packet, file_reciever_port, request_type)
        else:
            print(f"REQUEST TYPE WRONG IN SEND ERROR!! {str(request_type)} from http_packet {pre_http_packet}")
    
    # send from user to leader
    else:
        leader_id = min(fail_detector.membership_list.keys())
        send_packet(leader_id, http_packet, file_leader_port, request_type) # JC sends to leader and the leader port (then gets appended to leader_queue)
    

def put_file(http_packet):
    """
        This function puts the file from local to designated sdfs servers(4 servers)
    """
    local = http_packet['local_filename']
    sdfs_key = http_packet['sdfs_filename']
    if 'sdfs_directory' in http_packet:
        sdfs_key = http_packet['sdfs_directory'] + '/' + sdfs_key
    source = http_packet['request_source']
    print(f"From {str(source)} to {str(host_domain_name)} for {str(sdfs_key)}")
    cmd = f'scp -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null jorgejc2@{source}:{local} /home/jorgejc2/MP3_FILE/{sdfs_key}'
    try:
        result = subprocess.check_output(cmd, shell=True)
        logger.info(f"Complete {str(http_packet)} ")
        return_packet = {}
        return_packet['task_id'] = http_packet['task_id']
        return_packet['request_type'] = 'put_ack'
        return_packet['request_source'] = http_packet['request_source']
        return_packet['sdfs_filename'] = http_packet['sdfs_filename']
        if 'sdfs_directory' in http_packet:
            return_packet['sdfs_directory'] = http_packet['sdfs_directory']
        return_packet['replica_ip'] = host_domain_name
        send(return_packet, 'put_ack', True)

    except Exception as e:
        logger.error(f"Command: {cmd}, Error: {str(e)}")

def append_file(http_packet):
    """
    JC This functions appends to a file if it exists, or creates it for the first time and writes to it
    """
    local = http_packet['local_filename']
    sdfs = http_packet['sdfs_filename']
    sdfs_directory = http_packet['sdfs_directory']
    full_sdfs_path = '/home/jorgejc2/MP3_FILE/' + sdfs_directory + '/' + sdfs # full path with the file name
    temp_file_name = '/home/jorgejc2/MP3_FILE/' + sdfs_directory + '/' + time.strftime("%Y%m%d-%H%M%S") + str(int(abs(1e6*gauss(0, 1)))) + '.txt'
    source = http_packet['request_source']
    print(f"From {str(source)} to {str(host_domain_name)} for {str(full_sdfs_path)}")
    
    try:

        # JC check that the path exists and create it if not
        if not Path('/home/jorgejc2/MP3_FILE/' + sdfs_directory).is_dir():
            os.mkdir('/home/jorgejc2/MP3_FILE/' + sdfs_directory)

        # JC create a unique temp file name
        cmd = f'scp -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null jorgejc2@{source}:{local} {temp_file_name}'

        # JC check if the file exists; if so then append, if not then simply change name of temp file to new sdfs name
        if Path(full_sdfs_path).is_file():
            cmd = cmd + ' && ' + f'cat {temp_file_name} >> {full_sdfs_path}'
            # CK delete the tempfile 
            cmd = cmd + ' && ' + f'rm {temp_file_name}'        
        else:
            # JC changes the name of the temp file to the sdfs filename
            cmd = cmd + ' && ' + f'mv {temp_file_name} {full_sdfs_path}'

        result = subprocess.check_output(cmd, shell=True)
        logger.info(f"Complete {str(http_packet)} ")
        return_packet = {}
        return_packet['task_id'] = http_packet['task_id']
        return_packet['request_type'] = 'put_ack'
        return_packet['request_source'] = http_packet['request_source']
        return_packet['sdfs_filename'] = http_packet['sdfs_filename']
        return_packet['sdfs_directory'] = http_packet['sdfs_directory']
        return_packet['replica_ip'] = host_domain_name
        # add maple headers if they were included
        if 'maple_id' in http_packet:
            return_packet['maple_id'] = http_packet['maple_id']
            return_packet['total_keys'] = http_packet['total_keys']
        elif 'juice_id' in http_packet:
            return_packet['juice_id'] = http_packet['juice_id']
        send(return_packet, 'put_ack', True)

    except Exception as e:
        logger.error(f"Command: {cmd}, Error: {str(e)}")

def get_file(http_packet):
    """
    Server receieve get request, need to send file back to local
    Request need to have local, sdfs_file stored at {sdfs}
    """
    local = http_packet['local_filename']
    sdfs = http_packet['sdfs_filename']
    sdfs_file_path = sdfs
    if 'sdfs_directory' in http_packet:
        sdfs_file_path = http_packet['sdfs_directory'] + '/' + sdfs

    source = http_packet['request_source']
    cmd = f'scp -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null /home/jorgejc2/MP3_FILE/{sdfs_file_path} jorgejc2@{source}:{local}'
    try:
        result = subprocess.check_output(cmd, shell=True)
        logger.info(f"Complete {str(http_packet)} ")
        return_packet = {}
        return_packet['task_id'] = http_packet['task_id']
        return_packet['request_type'] = 'get_ack'
        return_packet['request_source'] = http_packet['request_source']
        return_packet['sdfs_filename'] = http_packet['sdfs_filename']
        if 'sdfs_directory' in http_packet:
            return_packet['sdfs_directory'] = http_packet['sdfs_directory']
        return_packet['replica_ip'] = host_domain_name
        send(return_packet, 'get_ack', True)
    except Exception as e:
        logger.error(f"Command: {cmd}, Error: {str(e)}")

def get_directory(http_packet):
    """
    JC Server receives get request for an entire directory, need to send directory back to the local destination
    Request needs to have local, sdfs_directory stored at {sdfs}
    Note: rsync is used here so that files at request vm are not overwritten by a copy to save bandwidth
    """
    local = http_packet['local_filename']
    sdfs_directory = http_packet['sdfs_directory']
    source = http_packet['request_source']
    cmd = f'rsync -e "ssh -o StrictHostKeyChecking=no" -a --ignore-existing /home/jorgejc2/MP3_FILE/{sdfs_directory}/* jorgejc2@{source}:{local}'
    try:
        result = subprocess.check_output(cmd, shell=True)
        logger.info(f"Complete {str(http_packet)} ")
        return_packet = {}
        return_packet['task_id'] = http_packet['task_id']
        return_packet['request_type'] = 'get_ack'
        return_packet['request_source'] = http_packet['request_source']
        return_packet['sdfs_filename'] = http_packet['sdfs_filename']
        return_packet['sdfs_directory'] = http_packet['sdfs_directory']
        return_packet['get_all'] = http_packet['get_all']
        return_packet['replica_ip'] = host_domain_name
        send(return_packet, 'get_ack', True)
    except Exception as e:
        logger.error(f"Command: {cmd}, Error: {str(e)}")

    return

def delete_file(http_packet):
    """
        This function deletes the file at current SDFS folder (4 servers executed)
    """
    sdfs_key = http_packet['sdfs_filename']
    if 'sdfs_directory' in http_packet:
        sdfs_key = http_packet['sdfs_directory'] + '/' + sdfs_key
    cmd = f'rm -f /home/jorgejc2/MP3_FILE/{sdfs_key}'
    try:
        result = subprocess.check_output(cmd, shell=True)
        logger.info(f"Complete {str(http_packet)} ")
        return_packet = {}
        return_packet['task_id'] = http_packet['task_id']
        return_packet['request_type'] = 'delete_ack'
        return_packet['request_source'] = http_packet['request_source']
        return_packet['sdfs_filename'] = http_packet['sdfs_filename']
        if 'sdfs_directory' in http_packet:
            return_packet['sdfs_directory'] = http_packet['sdfs_directory']
        return_packet['replica_ip'] = host_domain_name
        send(return_packet, 'delete_ack', True)

    except Exception as e:
        logger.error(f"Command: {cmd}, Error: {str(e)}")

def delete_directory(http_packet):
    """
        JC This function deletes an entire directory at the specified SDFS folder (multiple servers may be executing this)
    """
    sdfs_directory = http_packet['sdfs_directory']
    cmd = f'rm -rf /home/jorgejc2/MP3_FILE/{sdfs_directory}'
    try:
        result = subprocess.check_output(cmd, shell=True)
        logger.info(f"Complete {str(http_packet)} ")
        return_packet = {}
        return_packet['task_id'] = http_packet['task_id']
        return_packet['request_type'] = 'delete_ack'
        return_packet['request_source'] = http_packet['request_source']
        return_packet['sdfs_filename'] = http_packet['sdfs_filename']
        return_packet['sdfs_directory'] = http_packet['sdfs_directory']
        return_packet['delete_all'] = http_packet['delete_all']
        return_packet['replica_ip'] = host_domain_name
        send(return_packet, 'delete_ack', True)

    except Exception as e:
        logger.error(f"Command: {cmd}, Error: {str(e)}")

    return

def update_file(http_packet):
    """
        This function updates the file table for put/delete commands
    """
    try:
        if 'payload' in http_packet:
            new_file_location = http_packet['payload']
            filelocation_list.update(new_file_location) # {"machine1.log":[1,2,3]} -> {"machine1.log":[1,2,3], "machine2.log":[]}
            logger.info(f"File location list update {str(new_file_location)}")
        else:
            if 'delete_all' in http_packet:
                # delete all the files with the directory prefix
                for sdfs_key in list(filelocation_list.keys()):
                    if sdfs_key.split('/')[0] == http_packet['sdfs_directory']:
                        del filelocation_list[sdfs_key]
                        logger.info(f"Delete {str(sdfs_key)} Success")
            else:
                # delete the single file
                del_sdfs = http_packet['sdfs_filename']
                if 'sdfs_directory' in http_packet:
                    del_sdfs = http_packet['sdfs_directory'] + '/' + del_sdfs
                del filelocation_list[del_sdfs]
                logger.info(f"Delete {str(del_sdfs)} Success")
    except Exception as e:
        logger.error(f'Error {str(e)}')    

def maple_leader():
    """
    JC this is a thread run on the leader to start the maple processing
    """
    global curr_maple_juice
    curr_maple_juice['worker_vms'] = []
    curr_maple_juice['total_keys'] = []
    curr_maple_juice['curr_keys'] = []

    http_packet = curr_maple_juice['http_packet']
    maple_id = time.strftime("%Y%m%d-%H%M%S") + str(int(abs(1e6*gauss(0, 1))))
    curr_maple_juice['maple_id'] = maple_id
    additional_args = http_packet['additional_args']

    # argument for leader if fields should be parsed in each file
    parse_fields = False
    if len(additional_args) > 0 and additional_args[0].replace(' ','') == 'parse_fields':
        parse_fields = True
        additional_args[0] = []
    
    sdfs_directory = http_packet['sdfs_directory']
    num_maples = int(http_packet['num'])

    members = list(fail_detector.membership_list.keys())
    members.remove(host_domain_name)

    if len(members) < num_maples:
        print("MAPLE_LEADER: Downgrading num_maples from {} to {} from lack of vms".format(num_maples, len(members)))
        num_maples = len(members)

    # gather VM's that have the sdfs_directory
    rerun_command = True
    while(rerun_command == True):
        replica_vms = []
        for sdfs_key in list(filelocation_list.keys()):
            if sdfs_key.split('/')[0] == sdfs_directory:
                if filelocation_list[sdfs_key][0] not in replica_vms:
                    replica_vms.append(filelocation_list[sdfs_key][0])

        # clear the prepartition and partition_leader directories
        total_cmd = 'rm -rf /home/jorgejc2/MPs/ece428mp4/prepartition/ && mkdir /home/jorgejc2/MPs/ece428mp4/prepartition/ && ' 
        total_cmd += 'rm -rf /home/jorgejc2/MPs/ece428mp4/partition_leader/ && mkdir /home/jorgejc2/MPs/ece428mp4/partition_leader/ && '
        for i in range(len(replica_vms)):
            replica = replica_vms[i]

            cmd = f'rsync -e "ssh -o StrictHostKeyChecking=no" -a --ignore-existing jorgejc2@{replica}:/home/jorgejc2/MP3_FILE/{sdfs_directory}/* /home/jorgejc2/MPs/ece428mp4/prepartition/'
            if i < len(replica_vms) - 1:
                cmd = cmd + ' && '
            total_cmd = total_cmd + cmd

        try:
            result = subprocess.check_output(total_cmd, shell=True)
            rerun_command = False
            
        except Exception as e:
            logger.error(f"Command: {cmd}, Error: {str(e)}")
            rerun_command = True
            print("Failed to get all files needed for partitioning; sleeping for 5 seconds")
            time.sleep(5) # sleep for 5 seconds since membership list can take a bit to refresh from a failure

    prepartition_files = sorted(os.listdir('/home/jorgejc2/MPs/ece428mp4/prepartition/'))
    total_cmd = ''
    for i in range(len(prepartition_files)):
        prepartition_name = prepartition_files[i]
        prepartition_path = '/home/jorgejc2/MPs/ece428mp4/prepartition/' + prepartition_name
        cmd = ''

        if parse_fields:
            with open(prepartition_path, 'r', encoding='utf-8-sig') as curr_file:
                cr = csv.reader(curr_file)
                row1 = next(cr)
                additional_args[0].append((i, ','.join([c for c in row1])))
            cmd = f"sed -i '1d' {prepartition_path} && " # delete the first line of the csv file

        cmd = cmd + f"split -n l/{num_maples} -d -a 1 --additional-suffix=.csv {prepartition_path} /home/jorgejc2/MPs/ece428mp4/partition_leader/partition_{i}_"
        if i < len(prepartition_files) - 1:
            cmd = cmd + ' && '

        total_cmd += cmd

    result = subprocess.check_output(total_cmd, shell=True)

    # assign vms and send them their partition
    rerun_command = True
    while(rerun_command == True):

        workers = sorted(random.sample(members, num_maples))

        total_cmd = ''
        for i in range(len(workers)):
            worker = workers[i]
            for j in range(len(prepartition_files)):
                cmd = f'rsync -e "ssh -o StrictHostKeyChecking=no" -a --ignore-existing /home/jorgejc2/MPs/ece428mp4/partition_leader/partition_{j}_{i}.csv jorgejc2@{worker}:/home/jorgejc2/MPs/ece428mp4/partitions/partition_{j}.csv'
                if not ((i == len(workers) - 1) and (j == len(prepartition_files) - 1)):
                    cmd = cmd + ' && '
                total_cmd = total_cmd + cmd

        try:
            result = subprocess.check_output(total_cmd, shell=True)
            rerun_command = False
            
        except Exception as e:
            logger.error(f"Command: {cmd}, Error: {str(e)}")
            rerun_command = True
            print("Failed to assign maples; sleeping for 5 seconds")
            time.sleep(5) # sleep for 5 seconds since membership list can take a bit to refresh from a failure

    worker_http_packet = http_packet.copy()
    worker_http_packet['maple_id'] = maple_id
    worker_http_packet['num_partitions'] = len(prepartition_files)
    print("MAPLE_LEADER args are {} before dumping".format(additional_args))
    worker_http_packet['additional_args'] = additional_args

    curr_maple_juice['worker_vms'] = workers
    curr_maple_juice['total_keys'] = [-1 for i in range(len(workers))]
    curr_maple_juice['curr_keys'] = [0 for i in range(len(workers))]
    send(worker_http_packet, 'maple', False, workers)

def maple_request(http_packet):
    """
    JC this is a request from a leader to deal with some partitioned file
    """
    script_name = http_packet['exe'].split('.py')[0] # take only whats before .py if the extension is given
    maple_module = importlib.import_module(script_name)
    num_partitions = int(http_packet['num_partitions'])
    additional_args = http_packet['additional_args']
    maple_id = http_packet['maple_id']
    prefix = http_packet['sdfs_filename']

    try:
        # remove then create the temp directory
        if os.path.exists(maple_temp_directory) and os.path.isdir(maple_temp_directory):
            shutil.rmtree(maple_temp_directory)
        os.makedirs(maple_temp_directory)

        # takes: num_partitions, output_file_prefix, temp_directory, additional_arguments
        key_files = maple_module.maple_executable(num_partitions, prefix, maple_temp_directory, additional_args)

        # remove directory path if it was included
        key_files = [key_file.split('/')[-1] for key_file in key_files]

        # create http packet for each append
        append_http_packet = {}
        append_http_packet['request_type'] = 'append'
        append_http_packet['request_source'] = host_domain_name
        append_http_packet['sdfs_directory'] = prefix

        # additional parameters for maple to piggy back off of append
        append_http_packet['maple_id'] = maple_id
        append_http_packet['total_keys'] = len(key_files)

        if len(key_files) == 0:
            # maple finished successfully but no outputs were created
            # still send message to leader to let them know that the job was finished
            append_http_packet['request_type'] = 'maple_empty'
            send(append_http_packet, 'empty_maple', True)
        
        else:
            # append each key that was produced
            for key_file in key_files:

                # unique parameters in append_http_packet
                append_http_packet['task_id'] = host_domain_name + '_'+str(datetime.datetime.now())
                append_http_packet['sdfs_filename'] = key_file
                append_http_packet['local_filename'] = maple_temp_directory + key_file

                send(append_http_packet, 'append', True)

    except Exception as e:
        logger.error(f"Maple Executable: {script_name}, Error: {str(e)}")
    finally:
        # reset the partition directory 
        partition_directory = '/home/jorgejc2/MPs/ece428mp4/partitions/'
        if os.path.exists(partition_directory) and os.path.isdir(partition_directory):
            shutil.rmtree(partition_directory)
        os.makedirs(partition_directory)

def juice_leader():
    """
    JC this is a thread run on the leader to start the juice processing
    """
    global curr_maple_juice
    curr_maple_juice['worker_vms'] = []
    curr_maple_juice['finished_workers'] = []

    http_packet = curr_maple_juice['http_packet']
    juice_id = time.strftime("%Y%m%d-%H%M%S") + str(int(abs(1e6*gauss(0, 1))))
    curr_maple_juice['juice_id'] = juice_id
    
    prefix = http_packet['sdfs_directory']
    num_juices = int(http_packet['num'])

    # gather VM's that have the sdfs_directory
    rerun_command = True
    while(rerun_command == True):

        # create a random set set of workers
        members = list(fail_detector.membership_list.keys())
        members.remove(host_domain_name)

        if len(members) < num_juices:
            print("JUICE_LEADER: downgrading num_juices from {} to {} from lack of vms".format(num_juices, len(members)))
            num_juices = len(members)

        workers = sorted(random.sample(members, num_juices))

        # obtain all the replicas that would have the necessary files
        assigned_keys = defaultdict(set)
        iter = 0
        for sdfs_key in list(filelocation_list.keys()):
            if sdfs_key.split('/')[0] == prefix:
                # get the maple key and assign it to a random worker
                input_key = sdfs_key.split(prefix + '_')[-1].split('.')[-2] # removes the prefix before the key and the file extension after the key
                assigned_keys[workers[iter % num_juices] + '___' + filelocation_list[sdfs_key][0]].add(input_key)
                iter += 1

        if iter < num_juices:
            # get rid of unnecessary workers 
            print("JUICE_LEADER: downgrading num_juices from {} to {} from lack of keys".format(num_juices, len(list(assigned_keys.keys()))))
            num_juices = len(list(assigned_keys.keys()))
            workers = workers[:num_juices]

        if (len(list(assigned_keys.keys()))) == 0:
            # the input directory is empty or nonexistent, create an empty file as the output and finish reduce job here

            # update map/juice dict
            curr_maple_juice['worker_vms'] = [host_domain_name]
            curr_maple_juice['finished_workers'] = [True]
            # create empty output file and reset temporary juice directory at this vm
            temp_juice_output_path = juice_temp_directory + 'empty_output_' + time.strftime("%Y%m%d-%H%M%S") + str(int(abs(1e6*gauss(0, 1)))) + '.txt'
            cmd = f"rm -rf {juice_temp_directory} && mkdir {juice_temp_directory} && touch {temp_juice_output_path}"
            result = subprocess.check_output(cmd, shell=True)
            # create http packet for final output
            dest_sdfs_filename = http_packet['sdfs_filename']
            dest_sdfs_directory = dest_sdfs_filename.split('.')[0]
            append_http_packet = {}
            append_http_packet['request_type'] = 'append'
            append_http_packet['request_source'] = host_domain_name
            append_http_packet['sdfs_directory'] = dest_sdfs_directory

            # additional parameters for maple to piggy back off of append
            append_http_packet['juice_id'] = juice_id
            
            # unique parameters in append_http_packet
            append_http_packet['task_id'] = host_domain_name + '_'+str(datetime.datetime.now())
            append_http_packet['sdfs_filename'] = http_packet['sdfs_filename']
            append_http_packet['local_filename'] = temp_juice_output_path
            print(f"Finished juice, sending append with packet {append_http_packet}")
            send(append_http_packet, 'append', True)
            return

        # delete the juice_temp directory at each worker vm
        failed_for = False
        for worker in workers:
            cmd = f'ssh -o StrictHostKeyChecking=no jorgejc2@{worker} "rm -rf {juice_temp_directory} && mkdir {juice_temp_directory}"'

            try:
                result = subprocess.check_output(cmd, shell=True)
                
            except Exception as e:
                logger.error(f"Command: {cmd}, Error: {str(e)}")
                rerun_command = True
                print("Failed to initialize juices; sleeping for 5 seconds")
                time.sleep(5) # sleep for 5 seconds since membership list can take a bit to refresh from a failure
                failed_for = True
                break # break out of this for loop and try again
        
        if failed_for:
            continue

        # each key is the form 'worker_host_name____replica_host_name', val are the keys that the replica holds
        failed_for = False
        for key, val in assigned_keys.items():

            curr_worker = key.split('___')[0]
            curr_replica = key.split('___')[1]
            key_string = str(val).replace('\'','').replace(' ','')
            if len(val) == 1:
                key_string = key_string.replace('{', '').replace('}', '').replace(' ', '') # replace brackets if only one key is being copied or file expansion will fail; also remove spaces
            cmd = f'ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null jorgejc2@{curr_replica} "scp -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null /home/jorgejc2/MP3_FILE/{prefix}/{prefix}_{key_string}.txt jorgejc2@{curr_worker}:{juice_temp_directory}"'
            print("ASSIGNING JUICE FILES: ({}) -> ({}) Files {}".format(curr_replica, curr_worker, val))
            try:
                result = subprocess.check_output(cmd, shell=True)
                
            except Exception as e:
                logger.error(f"Command: {cmd}, Error: {str(e)}")
                print("Failed assigning work to juices; sleeping for 5 seconds")
                rerun_command = True
                failed_for = True
                time.sleep(5) # sleep for 5 seconds since membership list can take a bit to refresh from a failure
                break # break out of this for loop and try again
        
        if failed_for:
            continue

        rerun_command = False

    worker_http_packet = http_packet.copy()
    worker_http_packet['juice_id'] = juice_id

    curr_maple_juice['worker_vms'] = workers
    curr_maple_juice['finished_workers'] = [False for i in range(len(workers))]
    send(worker_http_packet, 'juice', False, workers)

def juice_request(http_packet):
    """
    JC this is a request from a leader to deal with some input files
    """
    script_name = http_packet['exe'].split('.py')[0] # take only whats before .py if the extension is given
    juice_module = importlib.import_module(script_name)
    dest_sdfs_filename = http_packet['sdfs_filename']
    dest_sdfs_directory = dest_sdfs_filename.split('.')[0]
    prefix = http_packet['sdfs_directory']
    additional_args = http_packet['additional_args']
    juice_id = http_packet['juice_id']

    try:

        # takes: num_partitions, output_file_prefix, temp_directory, additional_arguments
        temp_juice_output_path = juice_temp_directory + time.strftime("%Y%m%d-%H%M%S") + str(int(abs(1e6*gauss(0, 1)))) + '.txt'
        local_prefix_path = juice_temp_directory + prefix
        keys = [fname.split(prefix)[-1].split('.')[0] for fname in os.listdir(juice_temp_directory)]
        juice_module.juice_executable(local_prefix_path, keys, temp_juice_output_path, additional_args)

        # create http packet for final output
        append_http_packet = {}
        append_http_packet['request_type'] = 'append'
        append_http_packet['request_source'] = host_domain_name
        append_http_packet['sdfs_directory'] = dest_sdfs_directory

        # additional parameters for maple to piggy back off of append
        append_http_packet['juice_id'] = juice_id
        

        # unique parameters in append_http_packet
        append_http_packet['task_id'] = host_domain_name + '_'+str(datetime.datetime.now())
        append_http_packet['sdfs_filename'] = dest_sdfs_filename
        append_http_packet['local_filename'] = temp_juice_output_path
        print(f"Finished juice, sending append with packet {append_http_packet}")
        send(append_http_packet, 'append', True)

    except Exception as e:
        logger.error(f"Maple Executable: {script_name}, Error: {str(e)}")
    

def handle_request(clientsocket, ip):
    """
    These function handles are requests that are from the leader.
    """
    query = clientsocket.recv(4096)
    
    http_packet = query.decode(msg_format)
    http_packet = json.loads(http_packet)

    logger.info(f"Received Task {str(http_packet)}")
    # each of request_type might send x
    if http_packet['request_type'] == 'put':
        put_file(http_packet)
    elif http_packet['request_type'] == 'append':
        append_file(http_packet)
    elif http_packet['request_type'] == 'get':
        if 'get_all' in http_packet:
            get_directory(http_packet)
        else:
            get_file(http_packet)
    elif http_packet['request_type'] == 'delete':
        if 'delete_all' in http_packet:
            delete_directory(http_packet)
        else:
            delete_file(http_packet)
    elif http_packet['request_type'] == 'update':
        update_file(http_packet)
    elif http_packet['request_type'] == 'finish_ack':
        task_id = http_packet['task_id']
        print(f"Task {task_id} finished from all servers")
    
    elif http_packet['request_type'] == 'maple':
        maple_request(http_packet)
    elif http_packet['request_type'] == 'juice':
        juice_request(http_packet)

def reciever():
    logger.info("listening and dealing with requests")
    thread_pool = {}
            
    file_sockets['reciever'].listen()                 


    while True:
        '''
        listening query (accept each connection), trigger working thread per query
        '''
        clientsocket, clientip = file_sockets['reciever'].accept()     
        '''
        multithreading programming: label each thread with query's timestamp and client ip
        end_tasks: record task_id of finished threads
        thread_pool: dictionary, key: task_id, value:working thread
        '''

        task_id = str(clientip)+'_'+str(datetime.datetime.now())
        end_tasks = []
        thread_pool[task_id] = threading.Thread(target=handle_request, args=[clientsocket, clientip])
        thread_pool[task_id].start()
        '''
        multithreading programming: join finished threads. since dictionary can't be modified during iteration
        , add the finished tasks into end_tasks, then join those thread with end_tasks
        '''
        for task in thread_pool:
            if not thread_pool[task].is_alive():
                end_tasks.append(task)
        for task in end_tasks:
            thread_pool[task_id].join()
            del thread_pool[task]
            logger.info("Finish task:[{}]".format(task))

def send2Member():
    """
    This function is from the leader to prepare the http_packet to the members
    """
    global leader_queue # JC this global leader queue are all the packets sent to the leader by other VMs (which is when send(http_packet, request_type, True))
    global curr_maple_juice

    while True:

        remove_task = []
        waiting_write = defaultdict(lambda: False) # lambda: False means that a key is initialized as False or False is returned if the key does not exist
        waiting_read = defaultdict(lambda: False) 
        for i in range(len(leader_queue)):

            http_packet = leader_queue[i]

            location_packet = {}
            #schedule_counter = {'sdfsfilename':[R_count, W_count, R_pre, W_pre]} 
            #WRITE
            if http_packet['request_type'] == 'put': 
                sdfs_key = http_packet['sdfs_filename']
                if 'sdfs_directory' in http_packet:
                    sdfs_key = http_packet['sdfs_directory'] + '/' + sdfs_key
                if schedule_counter[sdfs_key][0]>0 or schedule_counter[sdfs_key][1]>0 \
                    or schedule_counter[sdfs_key][3]>=4:
                    waiting_write[sdfs_key] = True
                    continue
                else:
                    waiting_read[sdfs_key] = waiting_read[sdfs_key] # JC init to False ???
                    schedule_counter[sdfs_key][3] = 1
                    schedule_counter[sdfs_key][2] = 0
                    schedule_counter[sdfs_key][1] = 1
                remove_task.append(i)

                # select to do job
                members = list(fail_detector.membership_list.keys())
                # print("Members: ",members)
                members.remove(host_domain_name) # remove this VM so that another VM can fulfill the request

                if sdfs_key in filelocation_list:
                    replica_ips = filelocation_list[sdfs_key]
                else:
                    # does the job of assigning 4 replica VMs if the file does not exist in the filelocation_list
                    if len(members) >= 4:
                        replica_ips = sorted(random.sample(members, 4))
                    else:
                        replica_ips = sorted(random.sample(members, len(members)))

                print("Replica_ips ", replica_ips)
                filelocation_list[sdfs_key] = replica_ips
                # add counter after a job is exectued
                # JC it seems that no matter what, all replicas will receive a write; how is the file sourced to all replicas ???
                send(http_packet, 'put', False, replica_ips) # put received at all replicas
                location_packet['task_id'] = host_domain_name + '_'+str(datetime.datetime.now())  
                location_packet['request_type'] = 'update'
                location_packet['sdfs_filename'] = http_packet['sdfs_filename']
                if 'sdfs_directory' in http_packet:
                    location_packet['sdfs_directory'] = http_packet['sdfs_directory']
                location_packet['payload'] = {sdfs_key:replica_ips}
                send(location_packet, 'update', False) # send an update of the file's replication owners to all members

            # JC APPEND 
            elif http_packet['request_type'] == 'append':

                sdfs_key = http_packet['sdfs_directory'] + '/' + http_packet['sdfs_filename']

                if schedule_counter[sdfs_key][0]>0 or schedule_counter[sdfs_key][1]>0 \
                    or schedule_counter[sdfs_key][3]>=4:
                    waiting_write[sdfs_key] = True
                    continue
                else:
                    waiting_read[sdfs_key] = waiting_read[sdfs_key] # JC init to False ???
                    schedule_counter[sdfs_key][3] = 1
                    schedule_counter[sdfs_key][2] = 0
                    schedule_counter[sdfs_key][1] = 1
                remove_task.append(i)

                # select to do job
                members = list(fail_detector.membership_list.keys())
                # print("Members: ",members)
                members.remove(host_domain_name) # remove this VM so that another VM can fulfill the request

                sdfs_key = http_packet['sdfs_directory'] + '/' + http_packet['sdfs_filename']

                if sdfs_key in filelocation_list:
                    replica_ips = filelocation_list[sdfs_key]
                else:
                    # does the job of assigning 4 replica VMs if the file does not exist in the filelocation_list
                    if len(members) >= 4:
                        replica_ips = sorted(random.sample(members, 4))
                    else:
                        replica_ips = sorted(random.sample(members, len(members)))

                print("Replica_ips ", replica_ips)
                filelocation_list[sdfs_key] = replica_ips
                # add counter after a job is exectued
                # JC it seems that no matter what, all replicas will receive a write; how is the file sourced to all replicas ???
                send(http_packet, 'append', False, replica_ips) # put received at all replicas
                location_packet['task_id'] = host_domain_name + '_'+str(datetime.datetime.now())  
                location_packet['request_type'] = 'update'
                location_packet['sdfs_filename'] = http_packet['sdfs_filename']
                location_packet['sdfs_directory'] = http_packet['sdfs_directory']
                location_packet['payload'] = {sdfs_key:replica_ips}
                send(location_packet, 'update', False) # send an update of the file's replication owners to all members

            #READ
            elif http_packet['request_type'] == 'get':

                if 'get_all' in http_packet:
                    # JC request wants an entire directory, check that all files can be read
                    replica_vms = []
                    stall_get_all = False
                    for key in filelocation_list:

                        if key.split('/')[0] == http_packet['sdfs_directory']:
                            
                            if schedule_counter[key][0]>1 or schedule_counter[key][1]>0 \
                                or schedule_counter[key][2]>=4:
                                # JC check that this file can be read
                                waiting_read[key] = True
                                stall_get_all = True
                                break

                            if filelocation_list[key][0] not in replica_vms:
                                replica_vms.append(filelocation_list[key][0])
                    
                    if stall_get_all:
                        # JC at least one file cannot be read at this time
                        continue

                    for key in filelocation_list:

                        if key.split('/')[0] == http_packet['sdfs_directory']:
                            waiting_write[key] = waiting_write[key]
                            schedule_counter[key][3] = 0
                            schedule_counter[key][2] += 1
                            schedule_counter[key][0] += 1
                    remove_task.append(i)
                    send(http_packet, 'get', False, replica_vms) # get file from first replica


                else:
                    # JC only dealing with a single file
                    sdfs_key = sdfs_filename
                    if 'sdfs_directory' in http_packet:
                        sdfs_key = http_packet['sdfs_directory'] + '/' + sdfs_filename

                    if schedule_counter[sdfs_key][0]>1 or schedule_counter[sdfs_key][1]>0 \
                        or schedule_counter[sdfs_key][2]>=4:
                        waiting_read[sdfs_key] = True
                        continue
                    else:
                        waiting_write[sdfs_key] = waiting_write[sdfs_key]
                        schedule_counter[sdfs_key][3] = 0
                        schedule_counter[sdfs_key][2] += 1
                        schedule_counter[sdfs_key][0] += 1
                    remove_task.append(i)
                
                    # this should be chnaged, we need to get from a server and delete all file on servers
                    # should also consider the mechnism of maintaining file table

                    loc = filelocation_list[sdfs_key]
                    send(http_packet, 'get', False, loc) # get file from first replica


            elif http_packet['request_type'] == 'delete':

                #JC updated to use sdfs_key instead

                # JC counter check
                if 'delete_all' in http_packet:
                    # need to check all files

                    # Re-schedule Counter
                    stall_delete_all = False
                    for key in schedule_counter:
                        if key.split('/')[0] == http_packet['sdfs_directory']:
                            if schedule_counter[key][0]>0 or schedule_counter[key][1]>0 \
                                or schedule_counter[key][3]>=4:
                                waiting_write[key] = True
                                stall_delete_all = True

                    if stall_delete_all:
                        continue
                    else:
                        for key in schedule_counter:
                            if key.split('/')[0] == http_packet['sdfs_directory']:
                                waiting_read[key] = waiting_read[key]
                                schedule_counter[key][3] = 1
                                schedule_counter[key][2] = 0
                                schedule_counter[key][1] = 1

                else:
                    # JC only need to check a single file
                    sdfs_key = http_packet['sdfs_filename']
                    if 'sdfs_directory' in http_packet:
                        sdfs_key = http_packet['sdfs_directory'] + '/' + sdfs_key

                    # Re-schedule Counter
                    if schedule_counter[sdfs_key][0]>0 or schedule_counter[sdfs_key][1]>0 \
                        or schedule_counter[sdfs_key][3]>=4:
                        waiting_write[sdfs_key] = True
                        continue
                    else:
                        waiting_read[sdfs_key] = waiting_read[sdfs_key]
                        schedule_counter[sdfs_key][3] = 1
                        schedule_counter[sdfs_key][2] = 0
                        schedule_counter[sdfs_key][1] = 1

                remove_task.append(i)
                # Do Delete task here
                try:
                    if 'delete_all' in http_packet:
                        # JC separate, but need this message in the location packet for the send 'update' at the end
                        location_packet['delete_all'] = http_packet['delete_all']
                        # JC need to find replica VMs for EVERY file in the directory
                        replica_vms = []
                        for key in filelocation_list.keys():
                            if key.split('/')[0] == http_packet['sdfs_directory']:
                                for vm in filelocation_list[key]:
                                    if vm not in replica_vms:
                                        replica_vms.append(vm)
                        send(http_packet, http_packet['request_type'], False, replica_vms)
                    else:
                        send(http_packet, http_packet['request_type'], False, filelocation_list[sdfs_key])

                    # JC send update to all VMs and have them delete these folder locations in their filelist_directories
                    location_packet['task_id'] = host_domain_name + '_'+str(datetime.datetime.now())  
                    location_packet['request_type'] = 'update'
                    location_packet['sdfs_filename'] = http_packet['sdfs_filename']
                    if 'sdfs_directory' in http_packet:
                        location_packet['sdfs_directory'] = http_packet['sdfs_directory']
                    send(location_packet, 'update', False)
                except Exception as e:
                    logger.error(f"Error {str(e)}")

            elif http_packet['request_type'] == 'mv':
                # since this is changing the location, lock files as writes
                # this request gets the file's replicas, has them change the file's name, and sends an update to all VMs about the name change

                old_sdfs_key = old_sdfs_filename = http_packet['sdfs_filename']
                new_sdfs_filename = http_packet['local_filename']
                if 'sdfs_directory' in http_packet:
                    old_sdfs_key = http_packet['sdfs_directory'] + '/' + old_sdfs_filename

                if schedule_counter[old_sdfs_key][0]>0 or schedule_counter[old_sdfs_key][1]>0 \
                    or schedule_counter[old_sdfs_key][3]>=4:
                    waiting_write[old_sdfs_key] = True
                    continue
                else:
                    waiting_read[old_sdfs_key] = waiting_read[old_sdfs_key] # JC init to False ???
                    schedule_counter[old_sdfs_key][3] = 1
                    schedule_counter[old_sdfs_key][2] = 0
                    schedule_counter[old_sdfs_key][1] = 1
                    waiting_read[new_sdfs_filename] = waiting_read[new_sdfs_filename] # JC init to False ???
                    schedule_counter[new_sdfs_filename][3] = 1
                    schedule_counter[new_sdfs_filename][2] = 0
                    schedule_counter[new_sdfs_filename][1] = 1
                remove_task.append(i)

                # move the file at each replica
                replicas = filelocation_list[old_sdfs_key]
                for replica in replicas:
                    try:
                        cmd = f"ssh -o StrictHostKeyChecking=no jorgejc2@{replica} '"
                        if len(new_sdfs_filename.split('/')) == 2:
                            # the new sdfs filename includes a directory, create it if necessary
                            cmd = cmd + f"mkdir -p /home/jorgejc2/MP3_FILE/{new_sdfs_filename.split('/')[0]}/ && "
                        cmd = cmd + f"mv /home/jorgejc2/MP3_FILE/{old_sdfs_key} /home/jorgejc2/MP3_FILE/{new_sdfs_filename}' "
                        result = subprocess.check_output(cmd, shell=True)
                    except Exception as e:
                        print(e)

                filelocation_list[new_sdfs_filename] = replicas
                filelocation_list[old_sdfs_filename] = []

                location_packet['task_id'] = host_domain_name + '_'+str(datetime.datetime.now())  
                location_packet['request_type'] = 'update'
                location_packet['sdfs_filename'] = old_sdfs_filename
                if 'sdfs_directory' in http_packet:
                    location_packet['sdfs_directory'] = http_packet['sdfs_directory']
                send(location_packet, 'update', False) # send an update to delete the old file from each VM's file replication list
                location_packet['task_id'] = host_domain_name + '_'+str(datetime.datetime.now())
                location_packet['payload'] = {new_sdfs_filename:replicas}
                location_packet['sdfs_filename'] = new_sdfs_filename
                send(location_packet, 'update', False) # send an update with new filename to all VMs
                schedule_counter[new_sdfs_filename][1] = 0


            elif http_packet['request_type'] =='put_ack':
                # JC modified this to also check the directory since append will just use the 'put_ack' message
                global put_ack
                source = http_packet['request_source']
                sdfs_filename = http_packet['sdfs_filename']
                sdfs_key = sdfs_filename
                if 'sdfs_directory' in http_packet:
                    sdfs_key = http_packet['sdfs_directory'] + '/' + sdfs_key
                replica_ip = http_packet['replica_ip']
                put_ack[sdfs_key].append(replica_ip)
                check_list = set(list(fail_detector.membership_list.keys())) & set(filelocation_list[sdfs_key]) # intersection of file's assigned VM's and all alive VMs
                remove_task.append(i)
                if sorted(list(check_list)) == sorted(put_ack[sdfs_key]) or len(put_ack[sdfs_key])>=len(check_list): 
                    print(f"SEND FINISH ACK TO THE USER REQUEST SOURCE at {str(replica_ip)}, check_list is {str(check_list)}, put_ack is {str(sorted(put_ack[sdfs_key]))}")
                    put_ack[sdfs_key] = []
                    schedule_counter[sdfs_key][1] = 0
                    ack_packet = {}
                    ack_packet['request_type'] = 'finish_ack'
                    ack_packet['task_id'] = http_packet['task_id']
                    send(ack_packet, 'finish_ack', False, [source])

                    # finally check if the put had maple headers since maple commands piggy off of appends at the end
                    if bool(curr_maple_juice) and 'maple_id' in http_packet and 'maple_id' in curr_maple_juice and http_packet['maple_id'] == curr_maple_juice['maple_id']:
        
                        idx = curr_maple_juice['worker_vms'].index(http_packet['request_source'])
                        curr_maple_juice['total_keys'][idx] = int(http_packet['total_keys'])
                        curr_maple_juice['curr_keys'][idx] += 1

                        # check that curr keys matches total keys for each worker; if so then maple is done
                        if curr_maple_juice['total_keys'] == curr_maple_juice['curr_keys']:
                            maple_http_packet = curr_maple_juice['http_packet']
                            source = maple_http_packet['request_source']
                            sdfs_directory = maple_http_packet['sdfs_directory']
                            ack_packet = {}
                            ack_packet['request_type'] = 'finish_ack'
                            ack_packet['task_id'] = maple_http_packet['task_id']
                            send(ack_packet, 'finish_ack', False, [source])

                            # release all the locks on all the files that were read from the sdfs_directory
                            for key in schedule_counter.keys():
                                if key.split('/')[0] == sdfs_directory:
                                    schedule_counter[key][0] -= 1

                            # empty out the curr_maple_juice dictionary so that the next job can run
                            print("EMPTIED curr_maple_juice from maple command for next run")
                            curr_maple_juice = {}
                    elif bool(curr_maple_juice) and 'juice_id' in http_packet and 'juice_id' in curr_maple_juice and http_packet['juice_id'] == curr_maple_juice['juice_id']:
                        idx = curr_maple_juice['worker_vms'].index(http_packet['request_source'])
                        curr_maple_juice['finished_workers'][idx] = True

                        # check that all the workers have finished
                        if all(curr_maple_juice['finished_workers']):
                            juice_http_packet = curr_maple_juice['http_packet']
                            source = juice_http_packet['request_source']
                            sdfs_directory = juice_http_packet['sdfs_directory']
                            ack_packet = {}
                            ack_packet['request_type'] = 'finish_ack'
                            ack_packet['task_id'] = juice_http_packet['task_id']
                            send(ack_packet, 'finish_ack', False, [source])

                            # release all the locks on all the files that were read from the sdfs_directory
                            for key in schedule_counter.keys():
                                if key.split('/')[0] == sdfs_directory:
                                    schedule_counter[key][0] -= 1

                            # check if the user wanted the input files to be deleted
                            if int(juice_http_packet['delete_input']) == 1:
                                delete_http_packet = {}
                                delete_http_packet['task_id'] = host_domain_name + '_'+str(datetime.datetime.now())
                                delete_http_packet['sdfs_filename'] = ''
                                delete_http_packet['sdfs_directory'] = sdfs_directory
                                delete_http_packet['local_filename'] = ''
                                delete_http_packet['request_type'] = 'delete'
                                delete_http_packet['request_source'] = host_domain_name
                                delete_http_packet['delete_all'] = 1
                                send(delete_http_packet, 'delete', True)

                            # empty out the curr_maple_juice dictionary so that the next job can run
                            print("EMPTIED curr_maple_juice from juice command for next run")
                            curr_maple_juice = {}


            elif http_packet['request_type'] =='delete_ack':
                global delete_ack

                if 'delete_all' in http_packet:
                    # JC handle the deletion of this entire directory
                    source = http_packet['request_source']
                    sdfs_directory = http_packet['sdfs_directory']
                    replica_vms = []
                    # Find all the VMs that would have had the files in this sdfs directory
                    for key in filelocation_list.keys():
                        if key.split('/')[0] == sdfs_directory:
                            for vm in filelocation_list[key]:
                                if vm not in replica_vms:
                                    replica_vms.append(vm)

                    replica_ip = http_packet['replica_ip']
                    delete_ack[sdfs_directory].append(replica_ip)
                    check_list = set(fail_detector.membership_list.keys()) & set(replica_vms)
                    remove_task.append(i)
                    if sorted(list(check_list)) == sorted(delete_ack[sdfs_directory]) or len(delete_ack[sdfs_directory])>=len(check_list): 
                        delete_ack[sdfs_directory] = []
                        for key in list(filelocation_list.keys()):
                            if key.split('/')[0] == sdfs_directory:
                                schedule_counter[key][1] = 0
                                # after receive all acks, delete from file location list
                                del filelocation_list[key]
                        ack_packet = {}
                        ack_packet['request_type'] = 'finish_ack'
                        ack_packet['task_id'] = http_packet['task_id']
                        send(ack_packet, 'finish_ack', False, [source])

                else:
                    # JC handle the deletion of this single file
                    source = http_packet['request_source']
                    sdfs_filename = http_packet['sdfs_filename']
                    sdfs_key = sdfs_filename
                    if 'sdfs_directory' in http_packet:
                        sdfs_key = http_packet['sdfs_directory'] + '/' + sdfs_key
                    replica_ip = http_packet['replica_ip']
                    delete_ack[sdfs_key].append(replica_ip)
                    check_list = set(fail_detector.membership_list.keys()) & set(filelocation_list[sdfs_key])
                    remove_task.append(i)
                    if sorted(list(check_list)) == sorted(delete_ack[sdfs_key]) or len(delete_ack[sdfs_key])>=len(check_list): 
                        delete_ack[sdfs_key] = []
                        schedule_counter[sdfs_key][1] = 0
                        # after receive all acks, delete from file location list
                        del filelocation_list[sdfs_key]
                        ack_packet = {}
                        ack_packet['request_type'] = 'finish_ack'
                        ack_packet['task_id'] = http_packet['task_id']
                        send(ack_packet, 'finish_ack', False, [source])
            
            elif http_packet['request_type'] =='get_ack':
                global get_ack

                if 'get_all' in http_packet:
                    # JC deal with all the files related to this sdfs directory
                    replica_vms = [] # all the vms that are responsible for fulfilling the get_all
                    sdfs_directory = http_packet['sdfs_directory']
                    for key in schedule_counter.keys():
                        if key.split('/')[0] == http_packet['sdfs_directory']:
                            if filelocation_list[key][0] not in replica_vms:
                                replica_vms.append(filelocation_list[key][0])

                    get_ack[sdfs_directory].append(http_packet['replica_ip'])
                    check_list = set(fail_detector.membership_list.keys()) & set(replica_vms)
                    if sorted(list(check_list)) == sorted(get_ack[sdfs_directory]) or len(get_ack[sdfs_directory])>=len(check_list): 
                        # JC Refactor this logic for get
                        # JC Release read count for all files with the sdfs_directory
                        get_ack[sdfs_directory] = [] # Reset list
                        for key in schedule_counter.keys():
                            if key.split('/')[0] == sdfs_directory:
                                schedule_counter[key][0] -= 1

                        source = http_packet['request_source']
                        ack_packet = {}
                        ack_packet['request_type'] = 'finish_ack'
                        ack_packet['task_id'] = http_packet['task_id']
                        ack_packet['op'] = 'get_all'

                        send(ack_packet, 'finish_ack', False, [source])

                else:
                    sdfs_filename = http_packet['sdfs_filename']
                    sdfs_key = sdfs_filename
                    if 'sdfs_directory' in http_packet:
                        sdfs_key = http_packet['sdfs_directory'] + '/' + sdfs_filename
                    schedule_counter[sdfs_key][0] -= 1

                    source = http_packet['request_source']
                    ack_packet = {}
                    ack_packet['request_type'] = 'finish_ack'
                    ack_packet['task_id'] = http_packet['task_id']
                    send(ack_packet, 'finish_ack', False, [source])
                remove_task.append(i)

            # MAPLE
            elif http_packet['request_type'] == 'maple':
                # Leader will do the following this when receiving the maple command:
                # continue if a maple or juice task is currently running
                if bool(curr_maple_juice) and curr_maple_juice['original_task_id'] != http_packet['task_id']:
                    continue

                # populate maple_juice
                curr_maple_juice['original_task_id'] = http_packet['task_id']

                # get read count on all files in the requested sdfs directory
                # JC request wants an entire directory, check that all files can be read
                stall_get_all = False
                for key in filelocation_list:

                    if key.split('/')[0] == http_packet['sdfs_directory']:
                        if schedule_counter[key][0]>1 or schedule_counter[key][1]>0 \
                            or schedule_counter[key][2]>=4:
                            # JC check that this file can be read
                            waiting_read[key] = True
                            stall_get_all = True
                            break
                
                if stall_get_all:
                    # JC at least one file cannot be read at this time
                    continue

                for key in filelocation_list:

                    if key.split('/')[0] == http_packet['sdfs_directory']:
                        waiting_write[key] = waiting_write[key]
                        schedule_counter[key][3] = 0
                        schedule_counter[key][2] += 1
                        schedule_counter[key][0] += 1
                remove_task.append(i)

                # general
                curr_maple_juice['http_packet'] = http_packet
                curr_maple_juice['op'] = 'maple'
                maple_juice_thread = threading.Thread(target=maple_leader)
                maple_juice_thread.start()

            # JUICE
            elif http_packet['request_type'] == 'juice':
                # Leader will do the following this when receiving the maple command:
                # continue if a maple or juice task is currently running
                if bool(curr_maple_juice) and curr_maple_juice['original_task_id'] != http_packet['task_id']:
                    continue

                # populate maple_juice
                curr_maple_juice['original_task_id'] = http_packet['task_id']

                # get read count on all files in the requested sdfs directory
                # JC request wants an entire directory, check that all files can be read
                stall_get_all = False
                for key in filelocation_list:

                    if key.split('/')[0] == http_packet['sdfs_directory']:
                        if schedule_counter[key][0]>1 or schedule_counter[key][1]>0 \
                            or schedule_counter[key][2]>=4:
                            # JC check that this file can be read
                            waiting_read[key] = True
                            stall_get_all = True
                            break
                
                if stall_get_all:
                    # JC at least one file cannot be read at this time
                    continue

                for key in filelocation_list:

                    if key.split('/')[0] == http_packet['sdfs_directory']:
                        waiting_write[key] = waiting_write[key]
                        schedule_counter[key][3] = 0
                        schedule_counter[key][2] += 1
                        schedule_counter[key][0] += 1
                remove_task.append(i)

                # general
                curr_maple_juice['http_packet'] = http_packet
                curr_maple_juice['op'] = 'juice'
                maple_juice_thread = threading.Thread(target=juice_leader)
                maple_juice_thread.start()

            elif http_packet['request_type'] == 'maple_empty':
                # finally check if the put had maple headers since maple commands piggy off of appends at the end
                    if bool(curr_maple_juice) and 'maple_id' in http_packet and 'maple_id' in curr_maple_juice and http_packet['maple_id'] == curr_maple_juice['maple_id']:
        
                        idx = curr_maple_juice['worker_vms'].index(http_packet['request_source'])
                        curr_maple_juice['total_keys'][idx] = int(http_packet['total_keys'])

                        # check that curr keys matches total keys for each worker; if so then maple is done
                        if curr_maple_juice['total_keys'] == curr_maple_juice['curr_keys']:
                            maple_http_packet = curr_maple_juice['http_packet']
                            source = maple_http_packet['request_source']
                            sdfs_directory = maple_http_packet['sdfs_directory']
                            ack_packet = {}
                            ack_packet['request_type'] = 'finish_ack'
                            ack_packet['task_id'] = maple_http_packet['task_id']
                            send(ack_packet, 'finish_ack', False, [source])

                            # release all the locks on all the files that were read from the sdfs_directory
                            for key in schedule_counter.keys():
                                if key.split('/')[0] == sdfs_directory:
                                    schedule_counter[key][0] -= 1

                            # empty out the curr_maple_juice dictionary so that the next job can run
                            print("EMPTIED curr_maple_juice from maple command for next run")
                            curr_maple_juice = {}

            else:
               print(f"INVALID request_type {request_type}")

        # handle logic to avoid continous same operation and starvation
        for file_name, check in waiting_read.items():
            if not check:
                schedule_counter[file_name][3] = 0
        for file_name, check in waiting_write.items():
            if not check:
                schedule_counter[file_name][2] = 0

        # remove tasks that are done from job queue
        for task in remove_task[::-1]: # JC work backwards in the removal of tasks (backwards so that indices that go into leader_queue are preserved i.e. removing idx = 0 messes up all the other indices in remove_tasks)
            del leader_queue[task]
    

def rereplicate():
    """
        This function always detects if there are failures and proceed with rereplication
    """
    while True:
        maple_juice_failure = False

        while len(fail_detector.failure_queue) > 0:
            domain_name = fail_detector.failure_queue.popleft()
            print(f"Failure occured! {str(domain_name)}")

            # check if this was part of a maple_juice_failure
            if not maple_juice_failure and bool(curr_maple_juice) \
                and 'worker_vms' in curr_maple_juice and domain_name in curr_maple_juice['worker_vms']:
                maple_juice_failure = True

            for sdfs_key, ips in filelocation_list.items():
                if domain_name in ips:
                    if len(sdfs_key.split('/')) == 1:
                        sdfs_filename = sdfs_key
                        sdfs_directory = None
                    else:
                        sdfs_filename = sdfs_key.split('/')[1]
                        sdfs_directory = sdfs_key.split('/')[0]

                    # update filelocation_list for all
                    filelocation_list[sdfs_key].remove(domain_name)
                    location_packet = {}
                    location_packet['task_id'] = host_domain_name + '_'+str(datetime.datetime.now())  
                    location_packet['request_type'] = 'update'
                    location_packet['sdfs_filename'] = sdfs_filename
                    if sdfs_directory is not None:
                        location_packet['sdfs_directory'] = sdfs_directory
                    
                    send_fail = True
                    while send_fail: 
                    # create one new replica
                        mb_list = set(fail_detector.membership_list)
                        replica_source = random.choice(filelocation_list[sdfs_key])
                        dest = random.choice(list(mb_list - set(filelocation_list[sdfs_key])))

                        # If there is enough space to put replica
                        if dest:
                            # Add new replica destinaion if availble
                            filelocation_list[sdfs_key].append(dest)
                            http_packet = {}
                            http_packet['task_id'] = host_domain_name + '_'+str(datetime.datetime.now())  
                            http_packet['sdfs_filename'] = sdfs_filename
                            if sdfs_directory is not None:
                                http_packet['sdfs_directory'] = sdfs_directory
                                http_packet['local_filename'] = '/home/jorgejc2/MP3_FILE/' + sdfs_directory + '/' + sdfs_filename
                            else:
                                http_packet['local_filename'] = '/home/jorgejc2/MP3_FILE/' + sdfs_filename
                            http_packet['request_type'] = "put"
                            # If request_type == 'put': user input put localfilename, sdfs_filename, source == user host_domain, replica_ips == destination
                            http_packet['request_source'] = replica_source
                            send_fail = not (send(http_packet, 'rereplicate', False, [dest]))
                            if send_fail:
                                filelocation_list[sdfs_key].remove(dest)
                        
                        else:
                            send_fail = False
                    
                    # Send the location packet in 2 cases: 1. there is new replica destination 2. No new deplica destination, just remove it.
                    location_packet['payload'] = {sdfs_key:filelocation_list[sdfs_key]}
                    send(location_packet, 'update', False)

        if maple_juice_failure:
            if curr_maple_juice['op'] == 'maple':
                maple_thread = threading.Thread(target=maple_leader)
                maple_thread.start()
            elif curr_maple_juice['op'] == 'juice':
                maple_thread = threading.Thread(target=juice_leader)
                maple_thread.start()

def intro_new_join():
    while True:
        while len(fail_detector.filelocation_intro_queue) > 0:
            domain_name = fail_detector.filelocation_intro_queue.popleft()
            location_packet = {}
            location_packet['task_id'] = 'newjoin_' + host_domain_name + '_'+str(datetime.datetime.now())  
            location_packet['request_type'] = 'update'
            location_packet['payload'] = filelocation_list
            send(location_packet, 'update', False)

def leader_main():
    global leader_queue

    # Keep checking if self is leader
    while True:
        if len(fail_detector.membership_list.keys())>1:
            min_now = min(fail_detector.membership_list.keys())
            if min_now == host_domain_name:
                break
    
    rereplicate_thread = threading.Thread(target = rereplicate)
    rereplicate_thread.start()

    intro_new_join_thread = threading.Thread(target = intro_new_join)
    intro_new_join_thread.start()

    file_sockets['leader'].listen()
    # JC don't need to check if not the leader again because if this vm is no longer the leader, it has failed 
    while True:
        clientsocket, clientip = file_sockets['leader'].accept()
        query = clientsocket.recv(1024)
        http_packet = query.decode(msg_format)
        http_packet = json.loads(http_packet)
        # logger.info(f"Receive {http_packet['request_type']} from {http_packet['request_source']}")
        leader_queue.append(http_packet)
    

def send2Leader(request_type, sdfs_filename, local_filename = None, host_domain_name = host_domain_name, sdfs_directory = None, exe_arguments = None):
    """
    This function is to handle user inputs and prepare packet to send to leader.
    """

    http_packet = {}
    http_packet['task_id'] = host_domain_name + '_'+str(datetime.datetime.now())
    print(f"Task {http_packet['task_id']} starts! ")  
    http_packet['sdfs_filename'] = sdfs_filename
    http_packet['local_filename'] = local_filename
    http_packet['request_type'] = request_type
    http_packet['request_source'] = host_domain_name
    if sdfs_directory is not None:
        http_packet['sdfs_directory'] = sdfs_directory

    # use socket['result_port] to get result
    if request_type in ['put', 'get', 'delete', 'append', 'mv']:
        send(http_packet, request_type, True)
    elif request_type == 'get_all':
        http_packet['get_all'] = 1
        request_type = 'get'
        http_packet['request_type'] = request_type
        send(http_packet, request_type, True)
    elif request_type == 'delete_all':
        http_packet['delete_all'] = 1
        request_type = 'delete'
        http_packet['request_type'] = request_type
        send(http_packet, request_type, True)
    elif request_type == 'maple':
        # unpack additional maple arguments and update http_packet
        http_packet['exe'] = exe_arguments['exe']
        http_packet['num'] = exe_arguments['num']
        http_packet['additional_args'] = exe_arguments['additional_args']
        send(http_packet, request_type, True)
    
    elif request_type == 'juice':
        # unpack additional juice arguments and update http_packet
        http_packet['exe'] = exe_arguments['exe']
        http_packet['num'] = exe_arguments['num']
        http_packet['delete_input'] = exe_arguments['delete_input']
        http_packet['dest_filename'] = exe_arguments['dest_filename']
        http_packet['additional_args'] = exe_arguments['additional_args']
        send(http_packet, request_type, True)        

    else:
        print(f"INVALID request_type {request_type}")

def clean_local_sdfs_dir():
    try:
        # init sdfs
        cmd = 'rm -rf /home/jorgejc2/MP3_FILE'
        result = subprocess.check_output(cmd, shell=True)
        logger.info("successfully remove sdfs directory")
        cmd = 'mkdir -p /home/jorgejc2/MP3_FILE'
        result = subprocess.check_output(cmd, shell=True)
        logger.info("successfully create sdfs directory")
        # init local to get files from sdfs
        cmd = 'rm -rf /home/jorgejc2/MP3_LOCAL'
        result = subprocess.check_output(cmd, shell=True)
        logger.info("successfully remove local directory")
        cmd = 'rm -rf /home/jorgejc2/MPs/ece428mp4/prepartition'
        result = subprocess.check_output(cmd, shell=True)
        logger.info("successfully remove local directory")
        cmd = 'rm -rf /home/jorgejc2/MPs/ece428mp4/partition_leader'
        result = subprocess.check_output(cmd, shell=True)
        logger.info("successfully remove local directory")
        cmd = 'rm -rf /home/jorgejc2/MPs/ece428mp4/partitions'
        result = subprocess.check_output(cmd, shell=True)
        logger.info("successfully remove local directory")
        cmd = 'mkdir -p /home/jorgejc2/MP3_LOCAL'
        result = subprocess.check_output(cmd, shell=True)
        logger.info("successfully create local directory")
        cmd = 'mkdir -p /home/jorgejc2/MPs/ece428mp4/prepartition'
        result = subprocess.check_output(cmd, shell=True)
        logger.info("successfully create local directory")
        cmd = 'mkdir -p /home/jorgejc2/MPs/ece428mp4/partition_leader'
        result = subprocess.check_output(cmd, shell=True)
        logger.info("successfully create local directory")
        cmd = 'mkdir -p /home/jorgejc2/MPs/ece428mp4/partitions'
        result = subprocess.check_output(cmd, shell=True)
        logger.info("successfully create local directory")
    except Exception as e:
        logger.error(f"init local/sdfs dir error: {str(e)}")
    
        

if __name__ == "__main__":

    clean_local_sdfs_dir()

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)         
    hostip = socket.gethostname() 
    hostport = file_reciever_port               

    sock.bind((hostip, hostport))
    file_sockets['reciever'] = sock

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)         
    hostip = socket.gethostname() 
    hostport = file_leader_port               

    sock.bind((hostip, hostport))
    file_sockets['leader'] = sock

    server_thread = threading.Thread(target=fail_detector.start_gossiping)
    server_thread.start()

    leader_thread = threading.Thread(target=leader_main)
    leader_thread.start()

    listening_thread = threading.Thread(target = reciever)
    listening_thread.start()

    leader_function_thread = threading.Thread(target=send2Member)
    leader_function_thread.start()


    while True:
        user_inputs = input("Please Enter message for SDFS: ")
        # request_type = user_input.split(' ')[0]
        # SPECIFY LEADER TO MINIMUM ID

        #TODO: put sql commands here at top so that they can be transformed into proper maple and juice commands

        # first arg is sdfs_directory, second is reg ex expression, last is num vms to use
        sql_cmd = None
        query = None
        if len(user_inputs.split('\n')) == 1:

            if re.search("SELECT ALL FROM .*,.* WHERE .*==.*", user_inputs):
                sql_cmd = user_inputs
                query = 'JOIN'
            elif re.search("SELECT ALL FROM .* WHERE .*", user_inputs):
                sql_cmd = user_inputs
                query = 'FILTER'

        if sql_cmd is not None:
            print(f"SQL QUERY: {sql_cmd} was given, resolving to {query}")
            default_vms = 4
            
            if query == 'JOIN':
                # arg1:= sdfs_filename 1
                # arg2:= sdfs_filename 2
                # arg3:= sdfs_filename 1 column
                # arg4:= sdfs_filename 2 column
                # arg5:= number of vms to run on
                arg1 = sql_cmd.split('SELECT ALL FROM ')[1].split(',')[0].replace(' ', '')
                arg2 = sql_cmd.split(',')[1].split(' WHERE')[0].replace(' ', '')
                arg3 = sql_cmd.split('WHERE')[1].split('==')[0].replace(' ', '')
                arg4 = sql_cmd.split('==')[1].split(' vms=')[0].replace(' ', '')
                if len(sql_cmd.split('vms=')) == 1:
                    arg5 = default_vms
                else:
                    arg5 = int(sql_cmd.split('vms=')[1])
                print(f"arg1: {arg1}, arg2: {arg2}, arg3: {arg3}, arg4: {arg4}, arg5: {arg5}")
                sql_start_dir = 'SQLJOIN_'+time.strftime('%Y%m%d_%H%M%S')
                sql_prefix = 'PREMAPLE' + sql_start_dir
                sql_output = 'POST' + sql_prefix.split('PRE')[1] + '.txt'
                user_inputs = "mv {} {}/input_a.csv\nmv {} {}/input_b.csv\nmaple maple_join.py {} {} {} parse_fields {}=={}\njuice juice_join.py {} {} {} 0".format(arg1, sql_start_dir, arg2, sql_start_dir, arg5, sql_prefix, sql_start_dir, arg3, arg4, arg5, sql_prefix, sql_output)
                print(user_inputs)

            elif query == 'FILTER':
                # arg1:= sdfs_directory
                # arg2:= regular expression
                # arg3:= number of vms to run on 
                arg1 = sql_cmd.split('SELECT ALL FROM ')[1].split(' WHERE')[0].replace(' ', '')
                arg2 = sql_cmd.split('WHERE ')[1].split('vms=')[0].replace(' ', '')
                if len(sql_cmd.split('vms=')) == 1:
                    arg3 = default_vms
                else:
                    arg3 = int(sql_cmd.split('vms=')[1])
                print(f"arg1: {arg1}, arg2: {arg2}, arg3: {arg3}")
                sql_prefix = 'PRESQLFILTER_'+time.strftime('%Y%m%d_%H%M%S')
                sql_output = 'POST' + sql_prefix.split('PRE')[1] + '.txt'
                user_inputs = "maple maple_filter.py {} {} {} {}\njuice juice_filter.py 1 {} {} 1".format(arg3, sql_prefix, arg1, arg2, sql_prefix, sql_output)
                print(user_inputs)

        for user_input in user_inputs.split('\n'):
            request_type = user_input.split(' ')[0]

            try:
        
                if request_type.lower() == "put": # host start to leave the gossiping group
                    local_filename, sdfs_filename = user_input.split(' ')[1], user_input.split(' ')[2]
                    sdfs_directory = None
                    if len(user_input.split(' ')) == 4:
                        sdfs_directory = user_input.split(' ')[3]
                    send2Leader(request_type, sdfs_filename, local_filename, sdfs_directory=sdfs_directory)

                elif request_type.lower() == "append":
                    local_filename, sdfs_directory, sdfs_filename = user_input.split(' ')[1], user_input.split(' ')[2], user_input.split(' ')[3]
                    send2Leader(request_type, sdfs_filename, local_filename, sdfs_directory=sdfs_directory)
                
                elif request_type.lower() == "maple":
                    # if the fields are to be parsed, then the first argument must be parse_fields
                    exe_name, num_maples, sdfs_filename_prefix, sdfs_directory = user_input.split(' ')[1], user_input.split(' ')[2], user_input.split(' ')[3], user_input.split(' ')[4]
                    additional_args = []
                    if len(user_input.split(' ')) > 5:
                        for i in range(5, len(user_input.split(' '))):
                            additional_args.append(user_input.split(' ')[i])
                    # let the prefix be used as the sdfs_filename argument, and the input sdfs directory as the sdfs_directory for the leader to get
                    maple_args = {
                        'exe': exe_name,
                        'num': num_maples,
                        'additional_args': additional_args
                    }
                    send2Leader(request_type, sdfs_filename_prefix, sdfs_directory=sdfs_directory, exe_arguments=maple_args)
                
                elif request_type.lower() == 'juice':
                    exe_name, num_juices, sdfs_filename_prefix, sdfs_dest_filename, delete_input = user_input.split(' ')[1], user_input.split(' ')[2], user_input.split(' ')[3], user_input.split(' ')[4], user_input.split(' ')[5]
                    additional_args = []
                    if len(user_input.split(' ')) > 6:
                        for i in range(5, len(user_input.split(' '))):
                            additional_args.append(user_input.split(' ')[i])
                    juice_args = {
                        'exe': exe_name,
                        'num': num_juices,
                        'delete_input': delete_input,
                        'dest_filename': sdfs_dest_filename,
                        'additional_args': additional_args
                    }
                    send2Leader(request_type, sdfs_dest_filename, sdfs_directory=sdfs_filename_prefix, exe_arguments=juice_args)

                elif request_type.lower() == 'curr_maple_juice':
                    print(curr_maple_juice)

                elif request_type.lower() == 'get':
                    local_filename, sdfs_filename = user_input.split(' ')[2], user_input.split(' ')[1]
                    sdfs_directory = None
                    if len(user_input.split(' ')) == 4:
                        sdfs_directory = user_input.split(' ')[3]
                    send2Leader(request_type, sdfs_filename, local_filename, sdfs_directory=sdfs_directory)

                elif request_type.lower() == 'get_all':
                    sdfs_directory, local_path = user_input.split(' ')[1], user_input.split(' ')[2]
                    send2Leader(request_type, '*', local_path, sdfs_directory=sdfs_directory)
                
                elif request_type.lower() == 'delete':
                    sdfs_filename = user_input.split(' ')[1]
                    sdfs_directory = None
                    if len(user_input.split(' ')) == 3:
                        sdfs_directory = user_input.split(' ')[2]
                    send2Leader(request_type, sdfs_filename, sdfs_directory=sdfs_directory)

                elif request_type.lower() == 'delete_all':
                    sdfs_directory = user_input.split(' ')[1]
                    send2Leader(request_type, '*', sdfs_directory=sdfs_directory)

                elif request_type.lower() == 'mv':
                    sdfs_filename, new_sdfs_filename = user_input.split(' ')[1], user_input.split(' ')[2]
                    sdfs_directory = None
                    if len(sdfs_filename.split('/')) == 2:
                        sdfs_directory = sdfs_filename.split('/')[0]
                        sdfs_filename = sdfs_filename.split('/')[1]
                    send2Leader(request_type, sdfs_filename, new_sdfs_filename, sdfs_directory=sdfs_directory)

                elif request_type.lower() == 'ls':
                    sdfs_filename = user_input.split(' ')[1]
                    try:
                        print(f"Machines that store {str(sdfs_filename)} is : {str(filelocation_list[sdfs_filename])}")
                    except:
                        print(f"Machines that store {str(sdfs_filename)} is : None")
                
                elif user_input.lower() == 'store':
                    files = []
                    for k, v in filelocation_list.items():
                        if host_domain_name in v:
                            files.append(k)
                    print(f"Files store on {machine_id} is {str(files)}")
                
                elif request_type.lower() == 'multiread': # multiread sdfs_filename 2 7
                    sdfs_filename, m = user_input.split(' ')[1], user_input.split(' ')[2]
                    local_filename = f'/home/jorgejc2/MP3_LOCAL/{sdfs_filename}'
                    mems = list(fail_detector.membership_list.keys())
                    random_vms = sorted(random.sample(mems, k = int(m)))
                    print(f"Target VMS: {str(random_vms)}")
                    for dest_domain_name in random_vms:
                        send2Leader('get', sdfs_filename, local_filename, dest_domain_name)

                elif request_type.lower() == "multiwrite": # host start to leave the gossiping group
                    local_filename, sdfs_filename, m = user_input.split(' ')[1], user_input.split(' ')[2], user_input.split(' ')[3]
                    mems = list(fail_detector.membership_list.keys())
                    random_vms = sorted(random.sample(mems, k = int(m)))
                    print(f"Target VMS: {str(random_vms)}")
                    for dest_domain_name in random_vms:
                        send2Leader('put', sdfs_filename, local_filename, dest_domain_name)

                elif user_input.lower() == 'filetable':
                    print(f"Files table is {str(filelocation_list)}")

                ################### MP2 COMMANDS ########################
                elif user_input.lower() == "leave": # host start to leave the gossiping group
                    # Terminates gossiping thread here
                    leave_status = True 
                    logger.info("leave start")
                    for gossiping_func, gossiping_thread in dict(fail_detector.gossiping_threadpool).items():
                        logger.info(f"joining {str(gossiping_func)}")
                        gossiping_thread.join()
                        logger.info(f"finished joining {str(gossiping_func)}")
                        del fail_detector.gossiping_threadpool[gossiping_func]
                    assert len(fail_detector.gossiping_threadpool) == 0
                    membership_list = {}

                    #clean sockets
                    for sock in fail_detector.gossiping_sockets.values():
                        sock.close()
                    fail_detector.gossiping_sockets = {}
                    logger.info(f"Finished leaving: {host_domain_name}")

                elif user_input.lower()[:4] == "join": # host join gossiping group
                    # start gossiping thread here
                    msg_drop_rate = float(user_input.lower().split(' ')[-1])/100 
                    logger.writelog("Joined! Msg_drop_rate {}".format(str(msg_drop_rate)))
                    leave_status = False
                    suspicion_mode = False
                    T_fail = 4
                    fail_detector.gossiping()
                    fail_detector.gossiping_threadpool['plot'] = threading.Thread(target=fail_detector.plot_report)
                    fail_detector.gossiping_threadpool['plot'].start()

                elif user_input.lower() == 'suspicion': # host enable suspicion mode
                    fail_detector.suspicion_mode = not fail_detector.suspicion_mode
                    if fail_detector.suspicion_mode:
                        fail_detector.T_fail = 2
                    else:
                        fail_detector.T_fail = 4
                    logger.writelog("Suspicion mode is now {}".format(str(fail_detector.suspicion_mode)))

                elif user_input.lower()[0] == 'r': # host enable message drop
                    fail_detector.msg_drop_rate = float(user_input.lower().split(' ')[-1]) / 100
                    logger.writelog("Message rate is now {}".format(str(fail_detector.msg_drop_rate)))

                elif user_input.lower() == 'lm': # list current membership list
                    fail_detector.memberlist_lock.acquire()
                    logger.info("Membership List Now: {}".format(str(fail_detector.membership_list)))
                    fail_detector.memberlist_lock.release()

                elif user_input.lower() == 'm': # sorted version of 'lm'
                    # logger.info("lock debug: {}".format(str(debug_lock)))
                    fail_detector.memberlist_lock.acquire()
                    logger.info("Membership List Now: {}".format(str(sorted(membership_list.keys()))))
                    fail_detector.memberlist_lock.release()
                
                else:
                    print("Invalid Argument!")
            
            except Exception as e:
                print(str(e))

