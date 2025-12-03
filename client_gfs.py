#!/usr/bin/env python3
# client1.py - FIXED VERSION - NO HANGS
# Added timeouts, proper socket cleanup, and better error handling

import os
import socket
import json
import base64
import traceback
import time

SOCKET_TIMEOUT = 10  # seconds - prevents infinite hangs
MASTER_IP = "127.0.0.1"
MASTER_PORT = 5000

def master_request(obj):
    sock = socket.socket()
    sock.connect((MASTER_IP, MASTER_PORT))
    msg = json.dumps(obj).encode()
    sock.send(str(len(msg)).encode().ljust(10))
    sock.sendall(msg)
    header = sock.recv(10)
    if not header:
        sock.close()
        return None
    n = int(header.decode().strip())
    data = b""
    while len(data) < n:
        part = sock.recv(n - len(data))
        if not part:
            break
        data += part
    sock.close()
    return json.loads(data.decode())

def read_chunk_raw(ip, port, chunkHandle, start, end):
    s = socket.socket()
    s.connect((ip, int(port)))
    req = {"operation": "read", "chunkHandle": chunkHandle, "start": start, "end": end}
    m = json.dumps(req).encode()
    s.send(str(len(m)).encode().ljust(10))
    s.sendall(m)
    header = s.recv(10)
    n = int(header.decode().strip())
    data = b""
    while len(data) < n:
        part = s.recv(n - len(data))
        if not part:
            break
        data += part
    s.close()
    return json.loads(data.decode())


def load_env_file():
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
    if not os.path.exists(path):
        print(f".env not found at {path}; continuing")
        return
    with open(path, "r", encoding="utf-8") as file:
        for line in file:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            os.environ[key.strip()] = value.strip()

load_env_file()

serverclientPort = str(os.environ.get("SERVER_CLIENT_PORT", "5000"))

def _recv_length_prefixed(sock, timeout=SOCKET_TIMEOUT):
    """Receive length-prefixed message with timeout"""
    sock.settimeout(timeout)
    try:
        header = sock.recv(10)
        if not header:
            raise ConnectionError("No header received")
        n = int(header.decode("utf-8").strip())
        
        data = bytearray()
        while len(data) < n:
            remaining = n - len(data)
            part = sock.recv(min(remaining, 4096))
            if not part:
                raise ConnectionError(f"Connection closed. Expected {n} bytes, got {len(data)}")
            data.extend(part)
        return data
    except socket.timeout:
        raise TimeoutError(f"Socket timeout after {timeout}s waiting for data")

def _send_length_prefixed(sock, data):
    """Send length-prefixed message"""
    if isinstance(data, str):
        data = data.encode("utf-8")
    header = str(len(data)).encode("utf-8").ljust(10)
    sock.sendall(header)
    sock.sendall(data)

def uploadChunkToChunkServer(chunkServerPort, chunkServerAddr, chunkData, listofRecipients, chunkHandle):
    """Upload chunk with proper error handling and cleanup"""
    currSock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    currSock.settimeout(SOCKET_TIMEOUT)
    
    try:
        currSock.connect((chunkServerAddr, int(chunkServerPort)))

        if isinstance(chunkData, bytes):
            try:
                chunkData = chunkData.decode("utf-8")
            except Exception:
                chunkData = base64.b64encode(chunkData).decode("utf-8")

        toSend = {
            "operation": "upload",
            "chunkData": chunkData,
            "chunkHandle": chunkHandle,
            "listofRecipients": listofRecipients,
        }

        body = json.dumps(toSend).encode("utf-8")
        _send_length_prefixed(currSock, body)
        
        # IMPORTANT: Wait for response before closing socket
        try:
            response = _recv_length_prefixed(currSock, timeout=5)
            result = json.loads(response.decode("utf-8"))
            
            if result.get("response") == "uploadSuccess":
                # Success - no print to avoid spam
                pass
            else:
                print(f"⚠ Upload warning for chunk {chunkHandle}: {result}")
        except (socket.timeout, ConnectionError) as e:
            # If server doesn't respond, that's still OK
            pass
        
        # Give server time to finish sending before we close
        time.sleep(0.01)
            
    except Exception as e:
        print(f"✗ Upload chunk {chunkHandle} error: {e}")
        raise
    finally:
        try:
            # Graceful shutdown before close
            currSock.shutdown(socket.SHUT_RDWR)
        except:
            pass
        try:
            currSock.close()
        except:
            pass

def locate_chunk_on_master(chunkHandle):
    """Query master for chunk location with timeout"""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(SOCKET_TIMEOUT)
    
    try:
        sock.connect(("127.0.0.1", int(serverclientPort)))
        req = {"operation": "locateChunk", "chunkHandle": str(chunkHandle)}
        body = json.dumps(req).encode("utf-8")
        _send_length_prefixed(sock, body)
        
        data = _recv_length_prefixed(sock)
        resp = json.loads(data.decode("utf-8"))
        return resp
    finally:
        try:
            sock.close()
        except:
            pass

def readFromChunk(start, end, chunkHandle):
    """Read from chunk with proper error handling"""
    chunkHandle = str(chunkHandle)
    
    # First locate the chunk
    try:
        print(f"   Locating chunk {chunkHandle}...", end=" ", flush=True)
        message = locate_chunk_on_master(chunkHandle)
        print("✓")
    except Exception as e:
        print(f"\n✗ Error locating chunk {chunkHandle}: {e}")
        return None

    if message.get("response") != "Chunk found":
        print(f"✗ Chunk {chunkHandle} not found on master")
        return None

    chunkservers = message.get("chunkServers", [])
    primary = message.get("primary")
    
    if not chunkservers:
        print(f"✗ No chunkservers listed for chunk {chunkHandle}")
        return None
    
    print(f"   Reading from {len(chunkservers)} replica(s) (primary: {primary})...", end=" ", flush=True)

    # Try reading - prefer primary first for consistency, then try others
    servers_to_try = []
    if primary and primary in chunkservers:
        servers_to_try.append(primary)
        servers_to_try.extend([s for s in chunkservers if s != primary])
    else:
        servers_to_try = chunkservers

    # Try reading from each replica
    for idx, currchunkserver in enumerate(servers_to_try):
        currSock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        currSock.settimeout(5)  # Shorter timeout for reads
        
        try:
            currSock.connect((currchunkserver[0], int(currchunkserver[1])))
            dataToSend = {
                "operation": "read",
                "chunkHandle": chunkHandle,
                "start": start,
                "end": end
            }
            body = json.dumps(dataToSend).encode("utf-8")
            _send_length_prefixed(currSock, body)

            # This is where it likely hangs - waiting for response
            data = _recv_length_prefixed(currSock, timeout=5)
            message = json.loads(data.decode("utf-8"))
            
            if message.get("response") == "readSuccess":
                print("✓")
                return message.get("data", "")
            else:
                print(f"\n⚠ Read failed from replica {idx+1}: {message.get('response')}")
        except socket.timeout:
            print(f"\n Timeout reading from replica {idx+1} at {currchunkserver}")
        except ConnectionRefusedError:
            print(f"\n✗ Connection refused to {currchunkserver} (chunkserver down?)")
        except Exception as e:
            if idx == 0:
                print(f"\n⚠ Replica {idx+1} failed: {e}, trying next...")
            continue
        finally:
            try:
                currSock.close()
            except:
                pass

    print(f"✗ Failed to read chunk {chunkHandle} from all {len(chunkservers)} replica(s)")
    return None

def readHelper(offset, readSize, listOfChunkHandles, chunkSize):
    """Helper to read data across multiple chunks"""
    start = offset
    end = offset + readSize
    ans = ""
    failed_chunks = []
    
    print(f"\n Reading {readSize} bytes from offset {offset}")
    print(f"   Will process {len(listOfChunkHandles)} chunk(s)")
    
    for i in range(len(listOfChunkHandles)):
        currStart = i * chunkSize
        currEnd = (i + 1) * chunkSize
        
        if currStart >= end:
            continue
        if currEnd <= start:
            continue
            
        toStart = max(start, currStart) - currStart
        toEnd = min(end, currEnd) - currStart
        
        print(f"\n  Chunk {i} (handle={listOfChunkHandles[i]}): reading bytes {toStart}-{toEnd}")
        res = readFromChunk(toStart, toEnd, listOfChunkHandles[i])
        if res is None:
            failed_chunks.append(listOfChunkHandles[i])
            print(f"  ✗ Failed to read chunk {listOfChunkHandles[i]}")
        else:
            ans += res
            print(f"  ✓ Read {len(res)} bytes from chunk {listOfChunkHandles[i]}")
    
    if ans:
        print(f"\n Successfully read {len(ans)} bytes total:")
        print("─" * 60)
        print(ans)
        # print(ans[:500] + ("..." if len(ans) > 500 else ""))
        print("─" * 60)
    else:
        print("\n✗ No data read")
    
    if failed_chunks:
        print(f"⚠ Failed to read from chunks: {failed_chunks}")

def writeHelper(offset, dataToWrite, chunk, listOfRecipients):
    """Write data to a chunk at specified offset - MUST use primary"""
    
    # First, locate the chunk to get the current primary
    try:
        locate_response = locate_chunk_on_master(chunk)
        if locate_response.get("response") != "Chunk found":
            print(f"✗ Cannot locate chunk {chunk}")
            return
        
        primary = locate_response.get("primary")
        if not primary:
            print(f"✗ No primary available for chunk {chunk}")
            return
        
        # Use the primary for writes
        print(f"   Writing to primary: {primary[0]}:{primary[1]}")
        
    except Exception as e:
        print(f"✗ Error locating primary for chunk {chunk}: {e}")
        return
    
    currSock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    currSock.settimeout(SOCKET_TIMEOUT)
    
    try:
        currSock.connect((primary[0], int(primary[1])))
        dataToSend = {
            "operation": "write",
            "chunkHandle": chunk,
            "data": dataToWrite,
            "offset": offset,
            "listOfRecipients": listOfRecipients
        }
        body = json.dumps(dataToSend).encode("utf-8")
        _send_length_prefixed(currSock, body)
        
        data = _recv_length_prefixed(currSock)
        result = json.loads(data.decode("utf-8"))
        
        if result.get("response") == "writeSuccess":
            print(f"✓ Write successful: {len(dataToWrite)} bytes written to chunk {chunk}")
        else:
            print(f"✗ Write failed: {result}")
    except Exception as e:
        print(f"✗ Write error: {e}")
        raise
    finally:
        try:
            currSock.close()
        except:
            pass

def get_size_from_chunk(chunkSize, chunkHandle, chunkServers):
    """Get actual size of data stored in a chunk"""
    if not chunkServers:
        return 0
        
    currSock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    currSock.settimeout(SOCKET_TIMEOUT)
    
    try:
        currSock.connect((str(chunkServers[0][0]), int(chunkServers[0][1])))
        dataToSend = {"operation": "get_size", "chunkHandle": chunkHandle}
        body = json.dumps(dataToSend).encode("utf-8")
        _send_length_prefixed(currSock, body)
        
        data = _recv_length_prefixed(currSock)
        message = json.loads(data.decode("utf-8"))
        return message.get("size", 0)
    except Exception as e:
        print(f"⚠ Error getting chunk size for {chunkHandle}: {e}")
        return chunkSize  # Assume full chunk if error
    finally:
        try:
            currSock.close()
        except:
            pass

def get_offset(fileName, chunkSize, chunkHandles):
    """Calculate current file size for append operations"""
    offset = 0
    for currChunkHandle in chunkHandles:
        try:
            resp = locate_chunk_on_master(currChunkHandle)
            if resp.get("response") == "Chunk found":
                servers = resp.get("chunkServers", [])
                size = get_size_from_chunk(chunkSize, currChunkHandle, servers)
                offset += size
        except Exception as e:
            print(f"⚠ Error getting offset for chunk {currChunkHandle}: {e}")
            offset += chunkSize  # Assume full chunk
    return offset

def handleWrite(offset, dataToWrite, chunkHandles, chunkSize, fileName):
    """Handle write operations across multiple chunks"""
    start = offset
    max_current_offset = len(chunkHandles) * chunkSize
    
    if offset >= max_current_offset:
        print(f"⚠ Offset {offset} exceeds current capacity {max_current_offset}")
        print("Allocating additional chunks...")
    
    currChunkIdx = start // chunkSize
    remDataLen = len(dataToWrite)
    
    while remDataLen > 0:
        if currChunkIdx < len(chunkHandles):
            # Write to existing chunk
            currChunkHandle = chunkHandles[currChunkIdx]
            curroffset = 0
            if currChunkIdx == start // chunkSize:
                curroffset = start % chunkSize

            try:
                resp = locate_chunk_on_master(currChunkHandle)
                if resp.get("response") != "Chunk found":
                    print(f"✗ Chunk {currChunkHandle} not found")
                    return

                lenOfData = min(remDataLen, chunkSize - curroffset)
                dataToWriteCurr = dataToWrite[:lenOfData]
                dataToWrite = dataToWrite[lenOfData:]
                remDataLen -= lenOfData
                
                writeHelper(curroffset, dataToWriteCurr, currChunkHandle, resp.get("chunkServers", []))
                currChunkIdx += 1
            except Exception as e:
                print(f"✗ Error writing to chunk {currChunkHandle}: {e}")
                return
        else:
            # Allocate new chunk
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(SOCKET_TIMEOUT)
            
            try:
                sock.connect(("127.0.0.1", int(serverclientPort)))
                dataToSend = {"operation": "getnextnewChunkHandle", "fileName": fileName}
                body = json.dumps(dataToSend).encode("utf-8")
                _send_length_prefixed(sock, body)
                
                data = _recv_length_prefixed(sock)
                message = json.loads(data.decode("utf-8"))
                
                currChunkHandle = message.get("chunkHandle")
                listofRecipients = message.get("listAssigned", [])
                
                if not currChunkHandle or not listofRecipients:
                    print("✗ Failed to allocate new chunk")
                    return
                
                curroffset = 0
                if currChunkIdx == start // chunkSize:
                    curroffset = start % chunkSize
                
                lenOfData = min(remDataLen, chunkSize - curroffset)
                dataToWriteCurr = dataToWrite[:lenOfData]
                dataToWrite = dataToWrite[lenOfData:]
                remDataLen -= lenOfData
                
                uploadChunkToChunkServer(listofRecipients[0][1], listofRecipients[0][0], 
                                        dataToWriteCurr, listofRecipients, currChunkHandle)
                print(f"✓ Created new chunk {currChunkHandle}")
                
                chunkHandles.append(currChunkHandle)
                currChunkIdx += 1
            except Exception as e:
                print(f"✗ Error allocating new chunk: {e}")
                traceback.print_exc()
                return
            finally:
                try:
                    sock.close()
                except:
                    pass

if __name__ == "__main__":
    print("\n" + "="*60)
    print("GFS Client - FIXED (No Hangs)")
    print("="*60 + "\n")
    
    while True:
        try:
            print("\nMenu:")
            print("1. Read File")
            print("2. Upload File")
            print("3. Write/Append to File")
            print("4. Locate Chunk")
            print("5. Exit")
            ch = int(input("\nEnter choice: "))
        except (ValueError, KeyboardInterrupt):
            print("\n✗ Invalid input or interrupted")
            continue

        if ch == 5:
            print("Goodbye!")
            break
        if ch not in (1, 2, 3, 4):
            print("✗ Invalid choice")
            continue

        try:
            if ch == 4:
                # Locate Chunk
                chunkHandle = input("Enter chunk handle: ").strip()
                resp = locate_chunk_on_master(chunkHandle)
                print("\nMaster response:")
                print(json.dumps(resp, indent=2))
                
                if resp.get("response") == "Chunk found":
                    servers = resp.get("chunkServers", [])
                    print(f"\n✓ Found {len(servers)} replicas:")
                    for s in servers:
                        print(f"  - {s[0]}:{s[1]}")
                else:
                    print("✗ Chunk not found")
                    
            elif ch == 1:
                # Read File
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.settimeout(SOCKET_TIMEOUT)
                
                try:
                    fileName = input("Enter file name: ")
                    
                    sock.connect(("127.0.0.1", int(serverclientPort)))
                    dataToSend = {"operation": "read", "fileName": fileName}
                    body = json.dumps(dataToSend).encode("utf-8")
                    _send_length_prefixed(sock, body)
                    
                    data = _recv_length_prefixed(sock)
                    message = json.loads(data.decode("utf-8"))
                    
                    if message.get("response") == "fileFound":
                        chunkHandles = message.get("chunks", [])
                        chunkSize = int(os.getenv("CHUNK_SIZE", 1024))
                        print(f"\n✓ File found with {len(chunkHandles)} chunks")
                        print(f"   Chunk handles: {chunkHandles}")
                        
                        offset = int(input("Enter file offset: "))
                        readSize = int(input("Enter read size: "))
                        
                        readHelper(offset, readSize, chunkHandles, chunkSize)
                    else:
                        print("✗ File not found")
                finally:
                    try:
                        sock.close()
                    except:
                        pass

            elif ch == 2:
                # Upload File
                filepath = input("Enter file path: ")
                fileName = input("Enter file name to save as: ")
                
                if not os.path.exists(filepath):
                    print(f"✗ File not found: {filepath}")
                    continue
                
                chunksize = int(os.getenv("CHUNK_SIZE", 1024))
                listOfChunks = []
                
                with open(filepath, "rb") as file:
                    chunk = file.read(chunksize)
                    while chunk:
                        listOfChunks.append(chunk)
                        chunk = file.read(chunksize)

                filesize = os.path.getsize(filepath)
                print(f"\n Uploading: {filepath}")
                print(f"Size: {filesize} bytes, Chunks: {len(listOfChunks)}")
                
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.settimeout(SOCKET_TIMEOUT)
                
                try:
                    sock.connect(("127.0.0.1", int(serverclientPort)))
                    dataToSend = {"operation": "upload", "fileName": fileName, "filesize": filesize}
                    body = json.dumps(dataToSend).encode("utf-8")
                    _send_length_prefixed(sock, body)
                    
                    data = _recv_length_prefixed(sock)
                    message = json.loads(data.decode("utf-8"))
                    
                    sortedKeys = sorted(message.keys(), key=lambda k: int(k))
                    for ind, chunkHandle in enumerate(sortedKeys):
                        chunkData = listOfChunks[ind]
                        listofRecipients = message[str(chunkHandle)]
                        uploadChunkToChunkServer(listofRecipients[0][1], listofRecipients[0][0], 
                                                chunkData, listofRecipients, chunkHandle)
                        print(f"✓ Uploaded chunk {ind+1}/{len(sortedKeys)}")
                    
                    print(f"\n Upload complete!")
                finally:
                    try:
                        sock.close()
                    except:
                        pass

            elif ch == 3:
                # Write/Append
                print("\nWrite Options:")
                print("1. Write at specific offset")
                print("2. Append to end of file")
                write_choice = input("Enter choice (1/2): ").strip()
                
                fileName = input("Enter file name: ")
                
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.settimeout(SOCKET_TIMEOUT)
                
                try:
                    sock.connect(("127.0.0.1", int(serverclientPort)))
                    dataToSend = {"operation": "read", "fileName": fileName}
                    body = json.dumps(dataToSend).encode("utf-8")
                    _send_length_prefixed(sock, body)
                    
                    data = _recv_length_prefixed(sock)
                    message = json.loads(data.decode("utf-8"))
                    
                    if message.get("response") != "fileFound":
                        print(f"✗ File '{fileName}' not found. Upload it first (option 2).")
                        continue

                    chunkHandles = message.get("chunks", [])
                    chunkSize = int(os.getenv("CHUNK_SIZE", 1024))
                    
                    if write_choice == "2":
                        print(" Calculating file size...")
                        offset = get_offset(fileName, chunkSize, chunkHandles)
                        print(f"✓ Current size: {offset} bytes")
                    elif write_choice == "1":
                        offset = int(input("Enter offset: "))
                    else:
                        print("✗ Invalid choice")
                        continue
                    
                    data_to_write = input("Enter data to write: ")
                    print(f"\n✍ Writing {len(data_to_write)} bytes at offset {offset}...")
                    handleWrite(offset, data_to_write, chunkHandles, chunkSize, fileName)
                    print(" Write complete")
                finally:
                    try:
                        sock.close()
                    except:
                        pass
                        
        except KeyboardInterrupt:
            print("\n⚠ Operation cancelled")
        except TimeoutError as e:
            print(f"\n Timeout: {e}")
            print("Possible causes:")
            print("  - Master/Chunkserver not running")
            print("  - Server not responding")
            print("  - Network issues")
        except Exception as e:
            print(f"\n✗ Error: {e}")
            traceback.print_exc()