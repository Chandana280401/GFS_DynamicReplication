#!/bin/bash

# ---------- CONFIG ----------
NUM_CHUNK_SERVERS=5
CHUNKSERVER_SCRIPT="chunkserver_gfs.py"
MASTER_SCRIPT="master_gfs.py"
PROJECT_DIR=""   # keep empty to use current dir or set full path
# ----------------------------

cd "$PROJECT_DIR" 2>/dev/null || true

# Detect available terminal emulator
if command -v gnome-terminal &> /dev/null; then
    TERM_CMD="gnome-terminal -- bash -c"
elif command -v konsole &> /dev/null; then
    TERM_CMD="konsole -e bash -c"
elif command -v xfce4-terminal &> /dev/null; then
    TERM_CMD="xfce4-terminal --hold -e bash -c"
elif command -v xterm &> /dev/null; then
    TERM_CMD="xterm -hold -e"
else
    echo "No supported terminal emulator found."
    exit 1
fi

echo "Using terminal: $TERM_CMD"

# ---------- Start Master ----------
echo "Starting MASTER in new terminal..."
$TERM_CMD "echo 'MASTER RUNNING'; python3 $MASTER_SCRIPT; exec bash" &

sleep 2

# ---------- Start Chunkservers ----------
BASE_PORT=6001

for ((i=0; i<NUM_CHUNK_SERVERS; i++)); do
    PORT=$((BASE_PORT + i))
    DIR="chunkserver_$PORT"

    echo "Setting up directory for chunkserver: $DIR"
    # rm -r "$DIR"/*
    mkdir -p "$DIR"

    echo "Starting Chunkserver on port $PORT..."
    $TERM_CMD "echo 'CHUNKSERVER (PORT $PORT) RUNNING'; cd '$DIR'; python3 ../$CHUNKSERVER_SCRIPT $PORT; exec bash" &

    sleep 1
done

echo "All servers started in separate terminals!"
