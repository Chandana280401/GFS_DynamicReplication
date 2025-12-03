# GFS with Dynamic Replication

A Python implementation of Google File System with dynamic replication and primary/secondary chunk server model.

## Installation

```bash
# Install dependencies
pip install psutil

# Create configuration
cat > .env << EOF
SERVER_CLIENT_PORT=5000
SERVER_CHUNKSERVER_PORT=5001
CHUNK_SIZE=1024
MIN_REPLICA_FACTOR=2
MAX_REPLICA_FACTOR=5
EOF

# Create directories for chunk servers
mkdir -p chunks_{1,2,3,4}
```

## Running the System

### Option 1: Using run.sh (Automated)

```bash
chmod +x run.sh
./run.sh
```

This will start:

- 1 Master server
- 3 Chunk servers
- Opens client interface

### Option 2: Manual Start

#### 1. Start Master Server

```bash
# Terminal 1
python3 master_gfs.py
```

#### 2. Start Chunk Servers (minimum 3)

```bash
# Terminal 2
cd chunks_1 && python3 ../chunkserver_gfs.py

# Terminal 3
cd chunks_2 && python3 ../chunkserver_gfs.py

# Terminal 4
cd chunks_3 && python3 ../chunkserver_gfs.py
```

Wait 5 seconds for servers to register with master.

#### 3. Run Client

```bash
# Terminal 5
python3 client_gfs.py
```

**Client Menu:**

```
1. Read File
2. Upload File
3. Write/Append to File
4. Locate Chunk
5. Exit
```

## Configuration

Edit `.env` file:

```bash
SERVER_CLIENT_PORT=5000          # Master client port
SERVER_CHUNKSERVER_PORT=5001     # Master heartbeat port
CHUNK_SIZE=1024                  # Chunk size in bytes
MIN_REPLICA_FACTOR=2             # Minimum replicas
MAX_REPLICA_FACTOR=5             # Maximum replicas
```

## Dynamic Replication

Replicas scale automatically based on access patterns:

- 0-14 requests: 2 replicas
- 30-44 requests: 3 replicas
- 60+ requests: 5 replicas

Formula: `target_replicas = (total_requests // 15) + 1`

## Primary/Secondary Model

The master server implements lease-based write coordination:

- 60-second primary leases
- Serialized writes (no race conditions)
- Version-based consistency
- Automatic primary failover

## File Structure

```
GFS_DynRep/
├── master_gfs.py          # Master server
├── chunkserver_gfs.py     # Chunk server
├── client_gfs.py          # Client interface
├── run.sh                 # Automated startup script
├── .env                   # Configuration
├── metadata.json          # Master metadata (auto-generated)
└── chunks_1/, chunks_2/   # Chunk storage directories
```
