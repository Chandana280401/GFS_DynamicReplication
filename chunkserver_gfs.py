#!/usr/bin/env python3
# merged_chunkserver.py
# Merged version combining best features from both chunkserver implementations

import os
import socket
import json
import time
import threading
import random
import logging
import psutil

# ============ LOGGING SETUP ============
logging.basicConfig(
    level=logging.INFO,
    format='[%(asctime)s] [%(levelname)s] %(message)s'
)
logger = logging.getLogger('ChunkServer')

def load_env_file():
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
    if not os.path.exists(path):
        logger.warning(f".env not found at {path}; continuing without it")
        return

    with open(path, "r", encoding="utf-8") as file:
        for line in file:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            os.environ[key.strip()] = value.strip()

load_env_file()

# ============ GLOBAL STATE ============
listOfChunks = []
serverclientPort = str(os.environ.get("SERVER_CHUNKSERVER_PORT", os.environ.get("SERVER_CLIENT_PORT", "5000")))
listenPort = 0
currLoad = 0
lock = threading.Lock()
chunkAccessCount = {}  # per-chunk access tracking
# append dedup map: (chunkHandle, appendId) -> offset
append_history = {}

# ============ RESOURCE MONITORING ============
def get_system_metrics():
    try:
        cpu_usage = psutil.cpu_percent(interval=0.1)
        memory_info = psutil.virtual_memory()
        disk_info = psutil.disk_usage('/')
        io_counters = psutil.disk_io_counters() or None
        disk_io_rate = 0
        if io_counters:
            disk_io_rate = (io_counters.read_bytes + io_counters.write_bytes) / 1e6  # MB (since boot; approximated)

        net_io = psutil.net_io_counters() or None
        network_throughput = 0
        if net_io:
            network_throughput = (net_io.bytes_sent + net_io.bytes_recv) / 1e6

        return {
            "cpu_usage": cpu_usage,
            "memory_usage": memory_info.percent,
            "available_disk_space": (disk_info.free / disk_info.total) * 100 if disk_info.total else 100,
            "disk_io_rate": disk_io_rate,
            "network_throughput": network_throughput
        }
    except Exception as e:
        logger.error(f"Error collecting metrics: {e}")
        return {
            "cpu_usage": 0,
            "memory_usage": 0,
            "available_disk_space": 100,
            "disk_io_rate": 0,
            "network_throughput": 0
        }

def get_chunk_access_stats():
    with lock:
        return dict(chunkAccessCount)

def normalize_server(server):
    """Convert server tuple/list to list format [ip, port] with int port."""
    if isinstance(server, tuple):
        return [server[0], int(server[1])]
    if isinstance(server, list):
        return [server[0], int(server[1])]
    return server

# ============ HEARTBEAT MECHANISM ============
def sendPing(listenAddr, listePort):
    global listOfChunks, serverclientPort, currLoad, lock

    while True:
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(5)
            currListOfChunks = []
            with lock:
                currListOfChunks = list(listOfChunks)

            sock.connect(("127.0.0.1", int(serverclientPort)))

            metrics = get_system_metrics()
            chunk_stats = get_chunk_access_stats()

            dataToSend = {
                "operation": "ping",
                "chunkAddr": listenAddr,
                "chunkPort": int(listePort),
                "chunks": currListOfChunks,
                "load": currLoad,
                "cpu_usage": metrics["cpu_usage"],
                "memory_usage": metrics["memory_usage"],
                "available_disk_space": metrics["available_disk_space"],
                "disk_io_rate": metrics["disk_io_rate"],
                "network_throughput": metrics["network_throughput"],
                "chunk_access_stats": chunk_stats
            }

            body = json.dumps(dataToSend).encode("utf-8")
            # send 10-byte length prefix (master expects this)
            sock.send(str(len(body)).encode("utf-8").ljust(10))
            sock.sendall(body)

            with lock:
                currLoad = 0

            # master may respond (optional) - try to read length-prefixed response (non-blocking)
            try:
                header = sock.recv(10)
                if header:
                    n = int(header.decode("utf-8").strip())
                    resp = bytearray()
                    while len(resp) < n:
                        resp.extend(sock.recv(min(n - len(resp), 2048)))
                    # ignore response contents for now
            except socket.timeout:
                pass

            sock.close()
            logger.debug(f"Heartbeat sent. CPU: {metrics['cpu_usage']:.1f}%, Memory: {metrics['memory_usage']:.1f}%, Chunks: {len(currListOfChunks)}")

        except Exception as e:
            logger.error(f"Heartbeat error: {e}")

        time.sleep(3)

# ============ CHUNK OPERATIONS ============
def uploadChunk(chunHandle, chunkData, listofRecipients):
    global listOfChunks, listenPort, lock

    chunHandle = str(chunHandle)
    with lock:
        if chunHandle not in listOfChunks:
            listOfChunks.append(chunHandle)

    # Normalize recipients to lists and decide local storage
    try:
        normalized_recipients = [normalize_server(r) for r in listofRecipients]
        local_identifier = ["127.0.0.1", int(listenPort)]
        should_store_local = any(r[0] == "127.0.0.1" and int(r[1]) == int(listenPort) for r in normalized_recipients)

        if should_store_local:
            try:
                with open(chunHandle, "w", encoding="utf-8") as f:
                    if isinstance(chunkData, bytes):
                        chunkData = chunkData.decode("utf-8", errors="replace")
                    f.write(chunkData)
                logger.info(f"Chunk {chunHandle} stored locally")
                # remove local recipient entry
                normalized_recipients = [r for r in normalized_recipients if not (r[0] == "127.0.0.1" and int(r[1]) == int(listenPort))]
            except Exception as e:
                logger.error(f"Failed to store chunk {chunHandle}: {e}")
                with lock:
                    if chunHandle in listOfChunks:
                        listOfChunks.remove(chunHandle)
                return
    except Exception:
        # defensive: ignore mis-typed recipients
        normalized_recipients = listofRecipients

    if not normalized_recipients:
        return

    # replicate to one of the recipients (chain replication)
    try:
        randomReciever = random.choice(normalized_recipients)
        toSend = {
            "operation": "upload",
            "chunkData": chunkData,
            "chunkHandle": chunHandle,
            "listofRecipients": normalized_recipients,
        }
        msg = json.dumps(toSend).encode("utf-8")
        currSock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        currSock.settimeout(5)
        currSock.connect((randomReciever[0], int(randomReciever[1])))
        currSock.send(str(len(msg)).encode("utf-8").ljust(10))
        currSock.sendall(msg)
        currSock.close()
        logger.info(f"Chunk {chunHandle} replicated to {randomReciever}")
    except Exception as e:
        logger.error(f"Replication failed for chunk {chunHandle}: {e}")

def _apply_append_local(chunkHandle, appendId, data):
    """Apply append locally at server-chosen offset and record dedup mapping."""
    global append_history
    chunkPath = str(chunkHandle)
    # ensure file exists
    if not os.path.exists(chunkPath):
        with open(chunkPath, "w", encoding="utf-8") as _:
            pass
    # check for duplicate
    key = (str(chunkHandle), appendId)
    if key in append_history:
        return append_history[key]
    # compute current end offset
    with open(chunkPath, "r+", encoding="utf-8") as f:
        f.seek(0, 2)
        offset = f.tell()
        if not isinstance(data, str):
            data = str(data)
        f.write(data)
        f.flush()
    append_history[key] = offset
    logger.info(f"Chunk {chunkHandle}: Atomic append of {len(data)} bytes at offset {offset} (id={appendId})")
    return offset


def _replicate_append_to_peer(peer, chunkHandle, appendId, offset, data, timeout=5):
    try:
        toSend = {
            "operation": "replicate_append",
            "chunkHandle": str(chunkHandle),
            "appendId": appendId,
            "offset": offset,
            "data": data
        }
        msg = json.dumps(toSend).encode("utf-8")
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(timeout)
        s.connect((peer[0], int(peer[1])))
        s.send(str(len(msg)).encode("utf-8").ljust(10))
        s.sendall(msg)
        header = s.recv(10)
        if not header:
            s.close()
            return False
        n = int(header.decode("utf-8").strip())
        resp = bytearray()
        while len(resp) < n:
            part = s.recv(min(n - len(resp), 2048))
            if not part:
                break
            resp.extend(part)
        s.close()
        result = json.loads(resp.decode("utf-8"))
        return result.get("response") == "replicateAppendSuccess"
    except Exception as e:
        logger.error(f"Replicate append to peer {peer} failed: {e}")
        return False


def writechunk(chunkHandle, data, offset, listOfRecipients, mode="write"):
    global listOfChunks, listenPort

    try:
        # open existing chunk and write at offset or append
        chunkPath = str(chunkHandle)
        # create file if missing
        if not os.path.exists(chunkPath):
            with open(chunkPath, "w", encoding="utf-8") as _:
                pass

        if mode == "append":
            # Append mode: write at end of file
            with open(chunkPath, "a", encoding="utf-8") as f:
                if not isinstance(data, str):
                    data = str(data)
                f.write(data)
                logger.info(f"Chunk {chunkHandle}: Appended {len(data)} bytes")
        else:
            # Write mode: write at specific offset
            with open(chunkPath, "r+", encoding="utf-8") as f:
                # pad if offset beyond current size
                f.seek(0, 2)
                fileSize = f.tell()
                if offset > fileSize:
                    f.write(" " * (offset - fileSize))
                f.seek(offset)
                if not isinstance(data, str):
                    data = str(data)
                f.write(data)
                logger.info(f"Chunk {chunkHandle}: Wrote {len(data)} bytes at offset {offset}")

        # normalize and remove local server from recipients
        normalized_recipients = [normalize_server(r) for r in listOfRecipients]
        normalized_recipients = [r for r in normalized_recipients if not (r[0] == "127.0.0.1" and int(r[1]) == int(listenPort))]

        if not normalized_recipients:
            return "writeSuccess"

        # chain replication
        randomReciever = random.choice(normalized_recipients)
        toSend = {
            "operation": "write",
            "chunkHandle": chunkHandle,
            "data": data,
            "offset": offset,
            "mode": mode,
            "listOfRecipients": normalized_recipients,
        }
        msg = json.dumps(toSend).encode("utf-8")
        currSock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        currSock.settimeout(5)
        currSock.connect((randomReciever[0], int(randomReciever[1])))
        currSock.send(str(len(msg)).encode("utf-8").ljust(10))
        currSock.sendall(msg)

        lenToReceive = int(currSock.recv(10).decode("utf-8").strip())
        receivedData = bytearray()
        while len(receivedData) < lenToReceive:
            receivedData.extend(currSock.recv(min(lenToReceive - len(receivedData), 2048)))

        receivedData = json.loads(receivedData.decode("utf-8"))
        currSock.close()

        response = receivedData.get("response")
        return "writeSuccess" if response == "writeSuccess" else "writeFailed"

    except Exception as e:
        logger.error(f"Write failed: {e}")
        return "writeFailed"

# ============ CLIENT REQUEST HANDLER ============
def clientOperation(currSock):
    global listOfChunks, currLoad, lock

    with lock:
        currLoad += 1

    try:
        numberOfBytes = currSock.recv(10).decode("utf-8").strip()
        numberOfBytes = int(numberOfBytes)
        recivedData = bytearray()
        while len(recivedData) < numberOfBytes:
            toRecieveLength = min(numberOfBytes - len(recivedData), 2048)
            part = currSock.recv(toRecieveLength)
            if not part:
                break
            recivedData.extend(part)

        recivedData = recivedData.decode("utf-8")
        recivedData = json.loads(recivedData)
        operation = recivedData.get("operation")

        if operation == "upload":
            chunkData = recivedData.get("chunkData")
            chunkHandle = recivedData.get("chunkHandle")
            listofRecipients = recivedData.get("listofRecipients", [])
            
            try:
                uploadChunk(chunkHandle, chunkData, listofRecipients)
                response = {"response": "uploadSuccess", "chunkHandle": chunkHandle}
                logger.info(f"✓ Upload successful for chunk {chunkHandle}")
            except Exception as e:
                response = {"response": "uploadFailed", "error": str(e)}
                logger.error(f"✗ Upload failed for chunk {chunkHandle}: {e}")
            
            # Send response back to client
            response = json.dumps(response).encode("utf-8")
            currSock.send(str(len(response)).encode("utf-8").ljust(10))
            currSock.sendall(response)

        elif operation == "read":
            chunkHandle = recivedData.get("chunkHandle")
            start = int(recivedData.get("start", 0))
            end = int(recivedData.get("end", 0))
            print("HIIII")
            with lock:
                chunkAccessCount[chunkHandle] = chunkAccessCount.get(chunkHandle, 0) + 1

            try:
                with open(str(chunkHandle), "r", encoding="utf-8") as f:
                    f.seek(start)
                    data = f.read(end - start)
                    toSend = {"response": "readSuccess", "data": data}
                    logger.info(f"Read from chunk {chunkHandle}: {len(data)} bytes")
            except Exception as e:
                toSend = {"response": "readFailed"}
                logger.error(f"Read failed for chunk {chunkHandle}: {e}")

            toSend = json.dumps(toSend).encode("utf-8")
            currSock.send(str(len(toSend)).encode("utf-8").ljust(10))
            currSock.sendall(toSend)

        elif operation == "write":
            chunkHandle = recivedData.get("chunkHandle")
            data = recivedData.get("data")
            offset = int(recivedData.get("offset", 0))
            mode = recivedData.get("mode", "write")  # "write" or "append"

            with lock:
                chunkAccessCount[chunkHandle] = chunkAccessCount.get(chunkHandle, 0) + 1

            try:
                res = writechunk(chunkHandle, data, offset, recivedData.get("listOfRecipients", []), mode)
            except Exception as e:
                res = "writeFailed"
                logger.error(f"Write error: {e}")

            response = json.dumps({"response": res}).encode("utf-8")
            currSock.send(str(len(response)).encode("utf-8").ljust(10))
            currSock.sendall(response)

        elif operation == "get_size":
            chunkHandle = recivedData.get("chunkHandle")
            try:
                with open(str(chunkHandle), "r", encoding="utf-8") as file:
                    contents = file.read()
                    size = len(contents)
                response = {"response": "sizeSuccess", "size": size}
                logger.info(f"Size of chunk {chunkHandle}: {size} bytes")
            except Exception as e:
                response = {"response": "sizeFailed", "error": str(e)}
                logger.error(f"Get size failed: {e}")

            response = json.dumps(response).encode("utf-8")
            currSock.send(str(len(response)).encode("utf-8").ljust(10))
            currSock.sendall(response)

        elif operation == "atomic_append":
            chunkHandle = recivedData.get("chunkHandle")
            appendId = recivedData.get("appendId")
            data = recivedData.get("data")
            listOfRecipients = recivedData.get("listOfRecipients", [])

            with lock:
                chunkAccessCount[chunkHandle] = chunkAccessCount.get(chunkHandle, 0) + 1

            try:
                # apply locally and get server-chosen offset
                offset = _apply_append_local(chunkHandle, appendId, data)

                # replicate to peers (idempotent on peers)
                normalized_recipients = [normalize_server(r) for r in listOfRecipients]
                normalized_recipients = [r for r in normalized_recipients if not (r[0] == "127.0.0.1" and int(r[1]) == int(listenPort))]

                all_ok = True
                for peer in normalized_recipients:
                    ok = _replicate_append_to_peer(peer, chunkHandle, appendId, offset, data)
                    if not ok:
                        all_ok = False
                        logger.warning(f"Replication of append {appendId} to {peer} failed")
                if all_ok:
                    response = {"response": "appendSuccess", "offset": offset}
                else:
                    response = {"response": "appendPartial", "offset": offset}
            except Exception as e:
                logger.error(f"Atomic append error: {e}")
                response = {"response": "appendFailed", "error": str(e)}

            response = json.dumps(response).encode("utf-8")
            currSock.send(str(len(response)).encode("utf-8").ljust(10))
            currSock.sendall(response)

        elif operation == "replicate_append":
            chunkHandle = recivedData.get("chunkHandle")
            appendId = recivedData.get("appendId")
            offset = int(recivedData.get("offset", 0))
            data = recivedData.get("data")

            try:
                key = (str(chunkHandle), appendId)
                if key in append_history:
                    resp = {"response": "replicateAppendSuccess", "offset": append_history[key]}
                else:
                    # ensure file exists
                    chunkPath = str(chunkHandle)
                    if not os.path.exists(chunkPath):
                        with open(chunkPath, "w", encoding="utf-8") as _:
                            pass
                    # write at provided offset (pad if necessary)
                    with open(chunkPath, "r+", encoding="utf-8") as f:
                        f.seek(0, 2)
                        fileSize = f.tell()
                        if offset > fileSize:
                            f.write(" " * (offset - fileSize))
                        f.seek(offset)
                        if not isinstance(data, str):
                            data = str(data)
                        f.write(data)
                        f.flush()
                    append_history[key] = offset
                    resp = {"response": "replicateAppendSuccess", "offset": offset}
            except Exception as e:
                logger.error(f"Replicate append failed: {e}")
                resp = {"response": "replicateAppendFailed", "error": str(e)}

            resp = json.dumps(resp).encode("utf-8")
            currSock.send(str(len(resp)).encode("utf-8").ljust(10))
            currSock.sendall(resp)

        elif operation == "replicate":
            chunkHandle = recivedData.get("chunkHandle")
            listOfRecipients = recivedData.get("listOfRecipients", [])
            try:
                with open(str(chunkHandle), "r", encoding="utf-8") as f:
                    chunkData = f.read()
                    uploadChunk(chunkHandle, chunkData, listOfRecipients)
                response = {"response": "replicateSuccess"}
                logger.info(f"Replication initiated for chunk {chunkHandle}")
            except Exception as e:
                response = {"response": "replicateFailed", "error": str(e)}
                logger.error(f"Replication failed: {e}")

            response = json.dumps(response).encode("utf-8")
            currSock.send(str(len(response)).encode("utf-8").ljust(10))
            currSock.sendall(response)

        elif operation == "delete":
            chunkHandle = recivedData.get("chunkHandle")
            try:
                os.remove(str(chunkHandle))
                with lock:
                    if str(chunkHandle) in listOfChunks:
                        listOfChunks.remove(str(chunkHandle))
                    if chunkHandle in chunkAccessCount:
                        del chunkAccessCount[chunkHandle]
                response = {"response": "deleteSuccess"}
                logger.info(f"Chunk {chunkHandle} deleted")
            except Exception as e:
                response = {"response": "deleteFailed", "error": str(e)}
                logger.error(f"Delete failed: {e}")

            response = json.dumps(response).encode("utf-8")
            currSock.send(str(len(response)).encode("utf-8").ljust(10))
            currSock.sendall(response)

    except Exception as e:
        logger.error(f"Client operation error: {e}")

    finally:
        try:
            currSock.close()
        except:
            pass

def clientThread(clientSocket):
    while True:
        try:
            client, addr = clientSocket.accept()
            logger.info(f"Client connected: {addr}")
            threading.Thread(target=clientOperation, args=(client,), daemon=True).start()
        except Exception as e:
            logger.error(f"Client thread error: {e}")

# ============ MAIN ============
if __name__ == "__main__":
    logger.info("=" * 60)
    logger.info("GFS Chunkserver - Merged")
    logger.info("=" * 60)

    clientSocket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    clientSocket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    clientSocket.bind(("127.0.0.1", 0))
    clientSocket.listen(100)
    listenPort = clientSocket.getsockname()[1]

    logger.info(f"Chunkserver listening on port {listenPort}")
    logger.info(f"Master client port: {serverclientPort}")

    pingThread = threading.Thread(
        target=sendPing,
        args=("127.0.0.1", listenPort),
        daemon=True,
        name="HeartbeatSender"
    )
    pingThread.start()
    logger.info("Started heartbeat thread")

    cltThread = threading.Thread(
        target=clientThread,
        args=(clientSocket,),
        daemon=False,
        name="ClientListener"
    )
    cltThread.start()
    logger.info("Started client listener thread")

    logger.info("Chunkserver ready!")

    try:
        pingThread.join()
        cltThread.join()
    except KeyboardInterrupt:
        logger.info("Shutting down...")
