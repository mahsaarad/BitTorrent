Simple BitTorrent Client
This is a minimal, educational BitTorrent client implemented in Python 3. It supports downloading and seeding torrents by parsing .torrent files, communicating with HTTP and UDP trackers, connecting to peers, downloading pieces into memory, verifying piece hashes, writing to disk, and seeding to other peers.
Features

Bencode Parsing/Encoding: Decodes and encodes bencoded data for torrent files and tracker communication.
Tracker Support: Handles both HTTP and UDP trackers to retrieve peer lists.
Peer Communication: Implements the BitTorrent protocol for peer handshakes, bitfield exchange, piece requests, and uploads.
Multi-file Support: Supports both single-file and multi-file torrents with proper file allocation.
Piece Management: Manages piece downloads with hash verification, stores data in memory, and writes to disk upon completion.
Seeding: Continues to serve pieces to other peers after download completion.
Threaded Design: Uses threads for peer handling, tracker queries, and progress monitoring to ensure efficient operation.
Error Handling: Gracefully handles tracker failures, peer disconnections, and hash mismatches.

Prerequisites

Python 3.6 or higher
No external libraries are required (uses only Python standard library)

Installation

Clone or download this repository to your local machine.
Ensure Python 3 is installed.

Usage
Run the client from the command line with a .torrent file:
python3 torrent_client.py path/to/file.torrent --port 6882 --dest ./output --max-peers 40

Command-Line Arguments

torrent_file: Path to the .torrent file (required).
--port: Port for incoming peer connections (default: 6882).
--dest: Destination directory for downloaded files (default: ./output).
--max-peers: Maximum number of outbound peer connections (default: 40).

Example
python3 torrent_client.py example.torrent --port 6882 --dest ./downloads --max-peers 50

This command will:

Parse example.torrent.
Create a directory ./downloads (if it doesn't exist).
Connect to trackers and up to 50 peers.
Download the torrent content and save it to ./downloads.
Seed the torrent after completion until interrupted (Ctrl+C).

How It Works

Torrent Parsing: Reads and decodes the .torrent file to extract metadata (announce URLs, info hash, piece hashes, file structure).
Tracker Queries: Contacts HTTP/UDP trackers to obtain a list of peers.
Peer Connections: Establishes connections with peers, performs BitTorrent handshakes, and exchanges bitfield messages.
Download Management: Downloads pieces in blocks (16 KiB by default), verifies piece hashes, and writes verified pieces to disk.
Seeding: After completing the download, the client remains active to upload pieces to other peers.
Progress Monitoring: Periodically reports download progress, speed, and remaining pieces.

Limitations

Educational Focus: This is a minimal implementation for learning purposes, not optimized for production use.
No DHT Support: Does not implement Distributed Hash Table (DHT) for peer discovery.
No Magnet Links: Only supports .torrent files.
Basic Protocol Support: Implements core BitTorrent protocol features but omits extensions like fast resume or encryption.
Memory Usage: Stores pieces in memory during download, which may be inefficient for very large torrents.

Project Structure

torrent_client.py: Main script containing all functionality:
TorrentFile: Parses and stores torrent metadata.
HTTPTracker/UDPTracker: Handles tracker communication.
DownloadManager: Manages piece downloads, verification, and disk writes.
PeerHandler: Manages individual peer connections and protocol messages.
TorrentClient: Orchestrates tracker queries, peer connections, and listener for incoming peers.



Contributing
This is an educational project, but contributions are welcome! Feel free to submit issues or pull requests for bug fixes, optimizations, or additional features.
License
This project is licensed under the MIT License. See the LICENSE file for details (if included).
Acknowledgments

Inspired by the BitTorrent protocol specification (BEP-0003).
Built for educational purposes to understand peer-to-peer file sharing.
