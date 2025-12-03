#!/usr/bin/env python3
# master_merged.py
# Merged version combining best features from both master implementations

import socket
import threading
import os
import json
import time
from collections import deque, defaultdict
import logging
import random

# ============ LOGGING SETUP ============
logging.basicConfig(
    level=logging.INFO,
    format='[%(asctime)s] [%(levelname)s] %(message)s'
)
logger = logging.getLogger('MasterServer')

# ============ GLOBAL STATE ============
chunkToChunkServers = {}
listOfChunkServers = []            # list of tuples (ip, port)
nextnewChunkHandle = 0
fileToChunks = {}
chunkAccessCt = {}
lastFifteenSeconds = {}
mappingOfChunkserverload = {}
prevChunkserverPing = {}
chunkPopScore = {}
chunkserver_metrics = {}

# Configuration
lowerBoundOfRequests = 3
upperBoundOfRequests = 15
POP_SCORE_DECAY = 0.7
MIN_REPLICA_FACTOR = 2
MAX_REPLICA_FACTOR = 15
CHUNKSERVER_PING_TIMEOUT = 10
REPLICATION_TIMEOUT = 10
LEASE_DURATION = 10  # seconds for primary lease

# Rack mapping
chunkserver_rack_map = {}
lease_map = {}  # chunkHandle(str) -> {"primary": (ip,port), "expiry": float}

# Locks
metadata_lock = threading.Lock()
access_lock = threading.Lock()
metrics_lock = threading.Lock()

def load_env_file(filepath=".env"):
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), filepath)
    if not os.path.exists(path):
        logger.warning(f".env not found at {path}; using defaults")
        return
    with open(path, "r", encoding="utf-8") as file:
        for line in file:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            os.environ[key.strip()] = value.strip()

# ============ METADATA PERSISTENCE ============
def load_metadata():
    """Load metadata from disk on startup"""
    global fileToChunks, nextnewChunkHandle, chunkToChunkServers
    
    try:
        if not os.path.exists("metadata.json"):
            logger.info("No existing metadata found, starting fresh")
            return
            
        with open("metadata.json", "r", encoding="utf-8") as f:
            metadata = json.load(f)
            
        with metadata_lock:
            fileToChunks = metadata.get("fileToChunks", {})
            nextnewChunkHandle = metadata.get("nextnewChunkHandle", 0)
            
            # Convert lists back to tuples for chunkserver addresses
            raw_mapping = metadata.get("chunkToChunkServers", {})
            for chunk_handle, servers in raw_mapping.items():
                chunkToChunkServers[chunk_handle] = [tuple(s) if isinstance(s, list) else s for s in servers]
        
        logger.info(f"Metadata loaded: {len(fileToChunks)} files, {len(chunkToChunkServers)} chunks, next handle: {nextnewChunkHandle}")
        
    except Exception as e:
        logger.error(f"Failed to load metadata: {e}")
        logger.info("Starting with empty metadata")

def save_metadata():
    global fileToChunks, nextnewChunkHandle, chunkToChunkServers
    with metadata_lock:
        metadata = {
            "fileToChunks": fileToChunks,
            "nextnewChunkHandle": nextnewChunkHandle,
            "chunkToChunkServers": {k: [list(s) if isinstance(s, tuple) else s for s in v] for k, v in chunkToChunkServers.items()}
        }
    try:
        with open("metadata.json.tmp", "w", encoding="utf-8") as f:
            json.dump(metadata, f, indent=2)
        os.replace("metadata.json.tmp", "metadata.json")
        logger.debug("Metadata persisted")
    except Exception as e:
        logger.error(f"Failed to save metadata: {e}")

def periodic_save():
    while True:
        time.sleep(30)
        save_metadata()

# ============ RACK AWARENESS ============
def assign_rack_to_chunkserver(chunkserver, rack_id):
    key = tuple(chunkserver) if isinstance(chunkserver, list) else chunkserver
    chunkserver_rack_map[key] = rack_id
    logger.info(f"[Rack] ChunkServer {chunkserver} assigned to rack {rack_id}")

def get_chunkservers_by_rack(available_servers):
    rack_groups = defaultdict(list)
    for server in available_servers:
        key = tuple(server) if isinstance(server, list) else server
        rack_id = chunkserver_rack_map.get(key, 0)
        rack_groups[rack_id].append(server)
    return rack_groups

def select_replicas_with_rack_awareness(available_servers, num_replicas):
    if not available_servers:
        return []

    rack_groups = get_chunkservers_by_rack(available_servers)
    selected = []

    for rack_id in sorted(rack_groups.keys()):
        if len(selected) >= num_replicas:
            break
        rack_servers = rack_groups[rack_id]
        least_loaded = min(rack_servers, key=lambda s: mappingOfChunkserverload.get(tuple(s) if isinstance(s, list) else s, 0))
        selected.append(least_loaded)

    if len(selected) < num_replicas:
        remaining = [s for s in available_servers if s not in selected]
        remaining.sort(key=lambda s: mappingOfChunkserverload.get(tuple(s) if isinstance(s, list) else s, 0))
        selected.extend(remaining[:num_replicas - len(selected)])

    return selected[:num_replicas]


def select_replicas_with_distribution(available_servers, num_replicas, used_counts, current_loads):
    if len(available_servers) <= num_replicas:
        return available_servers[:num_replicas]

    def score(server):
        key = tuple(server) if isinstance(server, list) else server
        load = current_loads.get(key, 0)
        usage = used_counts.get(key, 0)
        # Heavy penalty for reuse, light for load
        return load + usage * 10.0 + random.random() * 0.1

    candidates = [(score(s), s) for s in available_servers]
    candidates.sort()
    selected = [s for _, s in candidates[:num_replicas]]

    return selected

# ============ EXTENDED HEARTBEAT PARSING ============
def parse_extended_heartbeat(heartbeat_data):
    chunkAddr = heartbeat_data.get("chunkAddr")
    chunkPort = int(heartbeat_data.get("chunkPort", 0))
    chunkserver_key = (chunkAddr, chunkPort)

    with metrics_lock:
        chunkserver_metrics[chunkserver_key] = {
            "chunks": heartbeat_data.get("chunks", []),
            "load": heartbeat_data.get("load", 0),
            "cpu_usage": heartbeat_data.get("cpu_usage", 0),
            "disk_io_rate": heartbeat_data.get("disk_io_rate", 0),
            "memory_usage": heartbeat_data.get("memory_usage", 0),
            "available_disk_space": heartbeat_data.get("available_disk_space", 0),
            "network_throughput": heartbeat_data.get("network_throughput", 0),
            "timestamp": time.time()
        }

    composite_load = (
        0.4 * (heartbeat_data.get("load", 0) / 100.0) +
        0.3 * (heartbeat_data.get("cpu_usage", 0) / 100.0) +
        0.2 * (heartbeat_data.get("disk_io_rate", 0) / (1.0 + heartbeat_data.get("disk_io_rate", 0))) +
        0.1 * (1 - (heartbeat_data.get("available_disk_space", 100) / 100.0))
    )

    with metrics_lock:
        mappingOfChunkserverload[chunkserver_key] = composite_load

def choose_primary(chunkHandle):
    global lease_map
    now = time.time()
    ch = str(chunkHandle)

    try:
        # with metadata_lock:

        lease = lease_map.get(ch)
        if lease and lease.get("expiry", 0) > now:
            return lease.get("primary")

        servers = chunkToChunkServers.get(ch, [])
        if not servers:
            return None

        # normalize servers
        normalized = []
        for s in servers:
            if isinstance(s, list):
                ip = s[0]
                port = int(s[1])
            else:
                ip, port = s
            normalized.append((ip, port))

        # pick least loaded safely
        def load(replica):
            return mappingOfChunkserverload.get(replica, 0)

        primary = min(normalized, key=load)

        lease_map[ch] = {
            "primary": primary,
            "expiry": now + LEASE_DURATION
        }

        return primary

    except Exception as e:
        print("[PRIMARY ERROR]", e)
        return None


def renew_lease_handler(chunkHandle, candidate):
    """Attempt to renew lease for candidate primary; return True if renewed."""
    ch = str(chunkHandle)
    now = time.time()
    with metadata_lock:
        lease = lease_map.get(ch)
        if lease and lease.get("primary") == candidate:
            lease["expiry"] = now + LEASE_DURATION
            lease_map[ch] = lease
            logger.debug(f"Lease renewed for chunk {ch} by {candidate}")
            return True
    return False

def update_pop_score(chunk_handle, access_count):
    if chunk_handle not in chunkPopScore:
        chunkPopScore[chunk_handle] = float(access_count)
    else:
        chunkPopScore[chunk_handle] = (
            POP_SCORE_DECAY * access_count +
            (1 - POP_SCORE_DECAY) * chunkPopScore[chunk_handle]
        )
    return chunkPopScore[chunk_handle]

# ============ REPLICATION MANAGEMENT ============
def increaseChunkReplica(chunkHandle, numReplica):
    global chunkToChunkServers, listOfChunkServers

    with metadata_lock:
        if str(chunkHandle) not in chunkToChunkServers:
            logger.warning(f"Chunk {chunkHandle} not found for replication")
            return

        current_count = len(chunkToChunkServers[str(chunkHandle)])
        current_servers = set(tuple(s) if isinstance(s, list) else s for s in chunkToChunkServers[str(chunkHandle)])
        available_servers = [s for s in listOfChunkServers if (tuple(s) if isinstance(s, list) else s) not in current_servers]

    numReplica = min(numReplica, len(available_servers))
    if numReplica == 0:
        logger.warning(f"No available chunkservers for replica increase of {chunkHandle}")
        return

    # Use distribution-aware selection to avoid concentrating chunks
    used_counts = defaultdict(int)
    current_loads = {tuple(s) if isinstance(s, list) else s: mappingOfChunkserverload.get(tuple(s) if isinstance(s, list) else s, 0) for s in available_servers}
    target_servers = select_replicas_with_distribution(available_servers, numReplica, used_counts, current_loads)

    with metadata_lock:
        if not chunkToChunkServers[str(chunkHandle)]:
            logger.error(f"No source available for replication of {chunkHandle}")
            return
        source_server = chunkToChunkServers[str(chunkHandle)][0]

    logger.info(f"[SCALE UP] Chunk {chunkHandle}: Replicas {current_count}→{current_count + numReplica}, PopScore={chunkPopScore.get(chunkHandle, 0):.2f}")

    dataToSend = {
        "operation": "replicate",
        "chunkHandle": str(chunkHandle),
        "listOfRecipients": [[s[0], s[1]] if isinstance(s, tuple) or isinstance(s, list) else s for s in target_servers]
    }

    try:
        currSock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        currSock.settimeout(REPLICATION_TIMEOUT)
        currSock.connect((source_server[0], int(source_server[1])))

        msg = json.dumps(dataToSend).encode("utf-8")
        currSock.sendall(str(len(msg)).encode("utf-8").ljust(10))
        currSock.sendall(msg)

        lenToReceive = int(currSock.recv(10).decode("utf-8").strip())
        response = bytearray()
        while len(response) < lenToReceive:
            response.extend(currSock.recv(min(lenToReceive - len(response), 2048)))

        result = json.loads(response.decode("utf-8"))
        currSock.close()

        if result.get("response") == "replicateSuccess":
            with metadata_lock:
                for server in target_servers:
                    server_tuple = tuple(server) if isinstance(server, list) else server
                    if server_tuple not in [tuple(s) if isinstance(s, list) else s for s in chunkToChunkServers[str(chunkHandle)]]:
                        chunkToChunkServers[str(chunkHandle)].append(server_tuple)
            logger.info(f"✓ Successfully replicated {chunkHandle} to {numReplica} new servers")

    except Exception as e:
        logger.error(f"✗ Failed to increase replicas for {chunkHandle}: {e}")

def decreaseChunkReplica(chunkHandle, numReplica):
    global chunkToChunkServers

    with metadata_lock:
        if str(chunkHandle) not in chunkToChunkServers:
            return

        current_servers = chunkToChunkServers[str(chunkHandle)][:]

        currNumReplica = len(current_servers)
        if currNumReplica <= MIN_REPLICA_FACTOR:
            return

        numReplica = min(numReplica, currNumReplica - MIN_REPLICA_FACTOR)
        if numReplica <= 0:
            return

    servers_by_load = sorted(
        current_servers,
        key=lambda s: mappingOfChunkserverload.get(tuple(s) if isinstance(s, list) else s, 0),
        reverse=True
    )
    servers_to_remove = servers_by_load[:numReplica]

    logger.info(f"[SCALE DOWN] Chunk {chunkHandle}: Replicas {currNumReplica}→{currNumReplica - numReplica}")

    for server in servers_to_remove:
        try:
            dataToSend = json.dumps({
                "operation": "delete",
                "chunkHandle": str(chunkHandle),
            }).encode("utf-8")

            currSock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            currSock.settimeout(REPLICATION_TIMEOUT)
            currSock.connect((server[0], int(server[1])))
            currSock.sendall(str(len(dataToSend)).encode("utf-8").ljust(10))
            currSock.sendall(dataToSend)

            lenToReceive = int(currSock.recv(10).decode("utf-8").strip())
            response = bytearray()
            while len(response) < lenToReceive:
                response.extend(currSock.recv(min(lenToReceive - len(response), 2048)))

            result = json.loads(response.decode("utf-8"))
            currSock.close()

            if result.get("response") == "deleteSuccess":
                with metadata_lock:
                    server_tuple = tuple(server) if isinstance(server, list) else server
                    servers_to_check = [tuple(s) if isinstance(s, list) else s for s in chunkToChunkServers[str(chunkHandle)]]
                    if server_tuple in servers_to_check:
                        idx = servers_to_check.index(server_tuple)
                        chunkToChunkServers[str(chunkHandle)].pop(idx)
                logger.info(f"✓ Deleted replica from {server}")

        except Exception as e:
            logger.error(f"✗ Failed to delete replica from {server}: {e}")

# ============ LOAD TRACKING ============
def chunkLoadTracker():
    global chunkAccessCt, lastFifteenSeconds, chunkPopScore

    while True:
        time.sleep(15)

        with metadata_lock:
            chunks = list(chunkToChunkServers.keys())

        for currChunk in chunks:
            currChunk_int = int(currChunk)
            with access_lock:
                currCt = chunkAccessCt.get(currChunk_int, 0)
                chunkAccessCt[currChunk_int] = 0

            if currChunk_int not in lastFifteenSeconds:
                lastFifteenSeconds[currChunk_int] = [0, deque(maxlen=4)]

            window = lastFifteenSeconds[currChunk_int]
            if len(window[1]) == window[1].maxlen:
                window[0] -= window[1][0]
            window[1].append(currCt)
            window[0] += currCt

            pop_score = update_pop_score(currChunk_int, currCt)

            with metadata_lock:
                if currChunk not in chunkToChunkServers:
                    continue
                currNumReplica = len(chunkToChunkServers[currChunk])

            total_requests = window[0]
            target_replicas = max(
                MIN_REPLICA_FACTOR,
                min(MAX_REPLICA_FACTOR, (total_requests // upperBoundOfRequests) + 1)
            )

            if currNumReplica < target_replicas:
                toAdd = target_replicas - currNumReplica
                threading.Thread(target=increaseChunkReplica, args=(currChunk_int, toAdd), daemon=True).start()
            elif currNumReplica > target_replicas:
                toRem = currNumReplica - target_replicas
                threading.Thread(target=decreaseChunkReplica, args=(currChunk_int, toRem), daemon=True).start()

# Add to master_gfs.py
def debug_configuration():
    """Debug current replication configuration"""
    print("\n=== REPLICATION CONFIGURATION ===")
    print(f"MIN_REPLICA_FACTOR: {MIN_REPLICA_FACTOR}")
    print(f"MAX_REPLICA_FACTOR: {MAX_REPLICA_FACTOR}") 
    print(f"upperBoundOfRequests: {upperBoundOfRequests}")
    print(f"lowerBoundOfRequests: {lowerBoundOfRequests}")
    print(f"POP_SCORE_DECAY: {POP_SCORE_DECAY}")
    
    # Test with your specific chunk
    test_chunk = "205"
    if test_chunk in chunkToChunkServers:
        replicas = len(chunkToChunkServers[test_chunk])
        pop_score = chunkPopScore.get(int(test_chunk), 0)
        access_count = chunkAccessCt.get(int(test_chunk), 0)
        print(f"Chunk {test_chunk}: {replicas} replicas, pop_score: {pop_score:.2f}, access_count: {access_count}")

# Call this function after load_metadata() in main

# ============ FAILURE DETECTION ============
def remove_dead_chunkserver(chunkserver):
    global chunkToChunkServers, listOfChunkServers
    
    chunkserver_tuple = tuple(chunkserver) if isinstance(chunkserver, list) else chunkserver
    
    with metadata_lock:
        if chunkserver_tuple in listOfChunkServers:
            listOfChunkServers.remove(chunkserver_tuple)

        if chunkserver_tuple in prevChunkserverPing:
            del prevChunkserverPing[chunkserver_tuple]

        if chunkserver_tuple in mappingOfChunkserverload:
            del mappingOfChunkserverload[chunkserver_tuple]

        if chunkserver_tuple in chunkserver_rack_map:
            del chunkserver_rack_map[chunkserver_tuple]

        chunks_needing_replication = []
        for chunk_handle in list(chunkToChunkServers.keys()):
            servers = [tuple(s) if isinstance(s, list) else s for s in chunkToChunkServers[chunk_handle]]
            if chunkserver_tuple in servers:
                idx = servers.index(chunkserver_tuple)
                chunkToChunkServers[chunk_handle].pop(idx)
                if len(chunkToChunkServers[chunk_handle]) < MIN_REPLICA_FACTOR:
                    chunks_needing_replication.append(chunk_handle)

    logger.warning(f"[FAILURE] ChunkServer {chunkserver_tuple} removed. {len(chunks_needing_replication)} chunks need re-replication")

    for chunk in chunks_needing_replication:
        needed = MIN_REPLICA_FACTOR - len(chunkToChunkServers.get(chunk, []))
        if needed > 0:
            threading.Thread(target=increaseChunkReplica, args=(int(chunk), needed), daemon=True).start()

def check_chunk_servers():
    while True:
        time.sleep(5)
        current_time = time.time()
        dead_servers = []

        with metadata_lock:
            for chunkserver, last_ping in list(prevChunkserverPing.items()):
                if current_time - last_ping > CHUNKSERVER_PING_TIMEOUT:
                    dead_servers.append(chunkserver)

        for server in dead_servers:
            remove_dead_chunkserver(server)


def lease_manager():
    """Expire leases periodically."""
    global lease_map
    while True:
        time.sleep(1)
        now = time.time()
        expired = []
        with metadata_lock:
            for ch, lease in list(lease_map.items()):
                if lease.get("expiry", 0) <= now:
                    expired.append((ch, lease.get("primary")))
                    del lease_map[ch]
        for ch, prim in expired:
            logger.info(f"[LEASE] Lease expired for chunk {ch} (primary was {prim})")

# ============ CLIENT OPERATIONS ============
def clientOperation(clientSocket):
    global nextnewChunkHandle, fileToChunks, listOfChunkServers

    try:
        lenOfMessage = int(clientSocket.recv(10).decode("utf-8").strip())
        messageReceived = bytearray()
        while len(messageReceived) < lenOfMessage:
            chunk = clientSocket.recv(min(lenOfMessage - len(messageReceived), 2048))
            if not chunk:
                break
            messageReceived.extend(chunk)

        messageReceived = json.loads(messageReceived.decode("utf-8"))
        operation = messageReceived.get("operation")

        if operation == "upload":
            fileName = str(messageReceived.get("fileName"))
            filesize = int(messageReceived.get("filesize", 0))
            chunkSize = int(os.getenv("CHUNK_SIZE", 1024))
            numChunks = (filesize + chunkSize - 1) // chunkSize

            with metadata_lock:
                chunk_handles = {}
                global nextnewChunkHandle

                available_servers = list(listOfChunkServers)
                if len(available_servers) < MIN_REPLICA_FACTOR:
                    logger.error(f"Not enough chunkservers available. Need {MIN_REPLICA_FACTOR}, have {len(available_servers)}")
                    response = {"response": "error", "message": "Not enough chunkservers"}
                    dataToSend = json.dumps(response).encode("utf-8")
                    clientSocket.sendall(str(len(dataToSend)).encode("utf-8").ljust(10))
                    clientSocket.sendall(dataToSend)
                    return

                # Track server usage to ensure distribution
                used_servers_count = defaultdict(int)
                
                # Get current load for all servers
                current_loads = {tuple(s) if isinstance(s, list) else s: mappingOfChunkserverload.get(tuple(s) if isinstance(s, list) else s, 0) 
                                for s in available_servers}

                for i in range(numChunks):
                    chunkHandle = nextnewChunkHandle
                    nextnewChunkHandle += 1
                    
                    # Calculate priority score for each server
                    target_servers = select_replicas_with_distribution(
                        available_servers,
                        MIN_REPLICA_FACTOR,
                        used_servers_count,
                        current_loads
                    )
                    
                    # Update usage count and virtual load
                    for server in target_servers:
                        server_key = tuple(server) if isinstance(server, list) else server
                        used_servers_count[server_key] += 1
                        current_loads[server_key] += 0.2
                    
                    chunk_handles[str(chunkHandle)] = target_servers
                    chunkToChunkServers[str(chunkHandle)] = list(target_servers)

                fileToChunks[fileName] = list(chunk_handles.keys())

            dataToSend = json.dumps(chunk_handles).encode("utf-8")
            clientSocket.sendall(str(len(dataToSend)).encode("utf-8").ljust(10))
            clientSocket.sendall(dataToSend)

        elif operation == "locateChunk":
            print("LOC CHUNK?")
            chunkHandle = str(messageReceived.get("chunkHandle"))
            with access_lock:
                if int(chunkHandle) not in chunkAccessCt:
                    chunkAccessCt[int(chunkHandle)] = 0
                chunkAccessCt[int(chunkHandle)] += 1

            with metadata_lock:
                if chunkHandle not in chunkToChunkServers:
                    response = {"response": "Chunk not found"}
                else:
                    # Convert tuples to lists for JSON
                    servers = [[s[0], s[1]] if isinstance(s, tuple) else s for s in chunkToChunkServers[chunkHandle]]
                    # determine primary and include in response
                    print("SERVERS:",servers)
                    primary = choose_primary(chunkHandle)
                    print("PRIMARY:",primary)
                    primary_list = [primary[0], primary[1]] if primary else None
                    response = {"response": "Chunk found", "chunkServers": servers, "primary": primary_list}

            print(response)
            dataToSend = json.dumps(response).encode("utf-8")
            clientSocket.sendall(str(len(dataToSend)).encode("utf-8").ljust(10))
            clientSocket.sendall(dataToSend)
        
        elif operation == "read":
            fileName = messageReceived.get("fileName")

            with metadata_lock:
                if fileName not in fileToChunks:
                    response = {"response": "fileNotFound"}
                else:
                    response = {
                        "response": "fileFound",
                        "chunks": fileToChunks[fileName]
                    }

            dataToSend = json.dumps(response).encode("utf-8")
            clientSocket.sendall(str(len(dataToSend)).encode("utf-8").ljust(10))
            clientSocket.sendall(dataToSend)

        elif operation == "getnextnewChunkHandle":
            fileName = messageReceived.get("fileName")
            
            with metadata_lock:
                chunkHandle = nextnewChunkHandle
                nextnewChunkHandle += 1
                
                target_servers = select_replicas_with_rack_awareness(list(listOfChunkServers), MIN_REPLICA_FACTOR)
                target_servers_list = [[s[0], s[1]] if isinstance(s, tuple) else s for s in target_servers]
                
                chunkToChunkServers[str(chunkHandle)] = list(target_servers)
                
                if fileName in fileToChunks:
                    fileToChunks[fileName].append(str(chunkHandle))
                else:
                    fileToChunks[fileName] = [str(chunkHandle)]
                
                # choose and record primary for this new chunk
                primary = choose_primary(chunkHandle)
                primary_list = [primary[0], primary[1]] if primary else None
                response = {
                    "chunkHandle": str(chunkHandle),
                    "listAssigned": target_servers_list,
                    "primary": primary_list
                }
            
            logger.info(f"Allocated new chunk {chunkHandle} for file {fileName}")
            
            dataToSend = json.dumps(response).encode("utf-8")
            clientSocket.sendall(str(len(dataToSend)).encode("utf-8").ljust(10))
            clientSocket.sendall(dataToSend)

        elif operation == "write":
            fileName = messageReceived.get("fileName")

            with metadata_lock:
                if fileName not in fileToChunks:
                    response = {"response": "fileNotFound"}
                else:
                    response = {
                        "response": "fileFound",
                        "chunks": fileToChunks[fileName]
                    }

            dataToSend = json.dumps(response).encode("utf-8")
            clientSocket.sendall(str(len(dataToSend)).encode("utf-8").ljust(10))
            clientSocket.sendall(dataToSend)

        elif operation == "write_append":
            fileName = messageReceived.get("fileName")

            with metadata_lock:
                if fileName not in fileToChunks:
                    response = {"response": "fileNotFound"}
                else:
                    response = {
                        "response": "fileFound",
                        "chunks": fileToChunks[fileName]
                    }

            dataToSend = json.dumps(response).encode("utf-8")
            clientSocket.sendall(str(len(dataToSend)).encode("utf-8").ljust(10))
            clientSocket.sendall(dataToSend)

    except Exception as e:
        logger.error(f"Client operation failed: {e}")
    finally:
        clientSocket.close()

# ============ CHUNKSERVER HEARTBEAT HANDLER ============
def chunkServerPingHandler(chunkserverSocket):
    global listOfChunkServers, prevChunkserverPing

    while True:
        try:
            chunkserver_conn, addr = chunkserverSocket.accept()
            try:
                header = chunkserver_conn.recv(10)
                if not header:
                    continue
                lenOfMessage = int(header.decode("utf-8").strip())
                messageReceived = bytearray()
                while len(messageReceived) < lenOfMessage:
                    chunk = chunkserver_conn.recv(min(lenOfMessage - len(messageReceived), 2048))
                    if not chunk:
                        break
                    messageReceived.extend(chunk)

                messageReceived = json.loads(messageReceived.decode("utf-8"))

                if messageReceived.get("operation") == "ping":
                    chunkAddr = messageReceived.get("chunkAddr")
                    chunkPort = int(messageReceived.get("chunkPort", 0))
                    chunkserver_key = (chunkAddr, chunkPort)

                    with metadata_lock:
                        if chunkserver_key not in listOfChunkServers:
                            listOfChunkServers.append(chunkserver_key)
                            assign_rack_to_chunkserver(chunkserver_key, len(listOfChunkServers) % 3)

                        prevChunkserverPing[chunkserver_key] = time.time()

                    parse_extended_heartbeat(messageReceived)
                    logger.debug(f"Heartbeat from {chunkserver_key}")
            finally:
                chunkserver_conn.close()
        except Exception as e:
            logger.error(f"Chunkserver heartbeat error: {e}")

# ============ LISTENER THREADS ============
def listenClientThread(serverClientSocket):
    while True:
        try:
            client, addr = serverClientSocket.accept()
            logger.info(f"Client connected: {addr}")
            threading.Thread(target=clientOperation, args=(client,), daemon=True).start()
        except Exception as e:
            logger.error(f"Client listener error: {e}")

def chunkServerThread(serverChunkSocket):
    chunkServerPingHandler(serverChunkSocket)

# ============ MAIN ============
if __name__ == "__main__":
    load_env_file()
    load_metadata()  # Load existing metadata on startup
    debug_configuration()

    serverclientport = int(os.getenv("SERVER_CLIENT_PORT", 5000))
    serverchunkport = int(os.getenv("SERVER_CHUNKSERVER_PORT", 5001))

    logger.info("=" * 60)
    logger.info("GFS Master Server - Merged")
    logger.info("=" * 60)
    logger.info(f"Client Port: {serverclientport}, Chunkserver Port: {serverchunkport}")
    logger.info("=" * 60)

    serverClientSocket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    serverClientSocket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    serverClientSocket.bind(("127.0.0.1", serverclientport))
    serverClientSocket.listen(100)

    serverChunkSocket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    serverChunkSocket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    serverChunkSocket.bind(("127.0.0.1", serverchunkport))
    serverChunkSocket.listen(100)

    threads = [
        threading.Thread(target=check_chunk_servers, daemon=True, name="FailureDetector"),
        threading.Thread(target=chunkLoadTracker, daemon=True, name="ReplicationManager"),
        threading.Thread(target=periodic_save, daemon=True, name="MetadataSaver"),
        threading.Thread(target=lease_manager, daemon=True, name="LeaseManager"),
        threading.Thread(target=listenClientThread, args=(serverClientSocket,), daemon=False, name="ClientListener"),
        threading.Thread(target=chunkServerThread, args=(serverChunkSocket,), daemon=False, name="ChunkServerListener")
    ]

    for t in threads:
        t.start()
        logger.info(f"Started thread: {t.name}")

    logger.info("Master server ready!")

    try:
        for t in threads[-2:]:
            t.join()
    except KeyboardInterrupt:
        logger.info("Shutting down...")
        save_metadata()
