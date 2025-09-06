#!/usr/bin/env python3
"""
torrent_client.py

Simple educational BitTorrent client (read .torrent, query trackers (HTTP/UDP),
connect to peers, download pieces into RAM, verify pieces, write to disk,
and seed to others).

Usage:
    python3 torrent_client.py <path/to/file.torrent> --port 6882 --dest ./output --max-peers 40
"""

import argparse
import os
import random
import socket
import struct
import hashlib
import threading
import time
import urllib.parse
import urllib.request
import sys

# -----------------------------
# Bencode (simple parser + encoder)
# -----------------------------

def parse_bencode(data: bytes):
    """Decode bencoded bytes into Python objects (dict/list/bytes/int)."""
    def _parse_from(pos):
        if data[pos:pos+1] == b'i':
            end = data.index(b'e', pos)
            return int(data[pos+1:end]), end + 1
        if data[pos:pos+1] == b'l':
            pos += 1
            lst = []
            while data[pos:pos+1] != b'e':
                val, pos = _parse_from(pos)
                lst.append(val)
            return lst, pos + 1
        if data[pos:pos+1] == b'd':
            pos += 1
            dct = {}
            while data[pos:pos+1] != b'e':
                key, pos = _parse_from(pos)
                val, pos = _parse_from(pos)
                if isinstance(key, bytes):
                    key = key.decode('utf-8', errors='ignore')
                dct[key] = val
            return dct, pos + 1
        # string
        colon = data.index(b':', pos)
        length = int(data[pos:colon])
        start = colon + 1
        return data[start:start+length], start + length

    result, _ = _parse_from(0)
    return result

def encode_bencode(item):
    """Encode Python int/bytes/str/list/dict into bencode bytes."""
    if isinstance(item, int):
        return b"i" + str(item).encode() + b"e"
    if isinstance(item, bytes):
        return str(len(item)).encode() + b":" + item
    if isinstance(item, str):
        return encode_bencode(item.encode())
    if isinstance(item, list):
        return b"l" + b"".join(encode_bencode(x) for x in item) + b"e"
    if isinstance(item, dict):
        encoded = b"d"
        for k in sorted(item.keys()):
            key = k.encode() if isinstance(k, str) else k
            encoded += encode_bencode(key)
            encoded += encode_bencode(item[k])
        encoded += b"e"
        return encoded
    raise TypeError("Unsupported type for bencode")

# -----------------------------
# Torrent metadata
# -----------------------------

class TorrentFile:
    def __init__(self, path):
        with open(path, 'rb') as f:
            raw = f.read()
        meta = parse_bencode(raw)
        if not isinstance(meta, dict):
            raise ValueError("Invalid torrent file")
        self.metadata = meta
        self.announce = meta.get('announce')
        self.announce_list = meta.get('announce-list', [])
        # flatten announce-list
        flat = []
        for x in self.announce_list:
            if isinstance(x, list):
                for v in x:
                    flat.append(v)
            else:
                flat.append(x)
        self.announce_list = flat
        self.info = meta.get('info')
        self.info_hash = hashlib.sha1(encode_bencode(self.info)).digest()
        self.piece_length = self.info.get('piece length')
        pieces = self.info.get('pieces')
        self.pieces = pieces if isinstance(pieces, bytes) else pieces.encode('latin1')
        self.num_pieces = len(self.pieces) // 20
        self.piece_hashes = [self.pieces[i*20:(i+1)*20] for i in range(self.num_pieces)]

        name = self.info.get('name')
        self.name = name.decode('utf-8') if isinstance(name, bytes) else name

        if 'length' in self.info:
            # single-file
            self.is_single = True
            self.total_length = self.info.get('length')
            self.files = [(self.name, self.total_length)]
        else:
            # multi-file
            self.is_single = False
            self.files = []
            total = 0
            for fi in self.info.get('files', []):
                ln = fi.get('length')
                path_components = [p.decode('utf-8') if isinstance(p, bytes) else p for p in fi.get('path')]
                relpath = os.path.join(*path_components)
                self.files.append((relpath, ln))
                total += ln
            self.total_length = total

# -----------------------------
# Tracker implementations
# -----------------------------

def parse_peer_compact(data: bytes):
    """Parse compact peer list (6 bytes per peer)."""
    peers = []
    for i in range(0, len(data), 6):
        if i+6 > len(data):
            break
        ip = socket.inet_ntoa(data[i:i+4])
        port = struct.unpack('!H', data[i+4:i+6])[0]
        peers.append((ip, port))
    return peers

class HTTPTracker:
    def __init__(self, url, info_hash, peer_id, port, left):
        self.url = url.decode('utf-8') if isinstance(url, bytes) else url
        self.info_hash = info_hash
        self.peer_id = peer_id
        self.port = port
        self.left = left

    def fetch(self, timeout=10):
        params = {
            'info_hash': self.info_hash,
            'peer_id': self.peer_id,
            'port': str(self.port).encode(),
            'uploaded': b'0',
            'downloaded': b'0',
            'left': str(self.left).encode(),
            'compact': b'1',
            'event': b'started'
        }
        # build querystring, encoding bytes properly
        parts = []
        for k, v in params.items():
            if isinstance(v, bytes):
                parts.append(f"{k}={urllib.parse.quote_from_bytes(v)}")
            else:
                parts.append(f"{k}={urllib.parse.quote(str(v))}")
        qs = "&".join(parts)
        url = f"{self.url}{'&' if '?' in self.url else '?'}{qs}"
        try:
            with urllib.request.urlopen(url, timeout=timeout) as r:
                data = r.read()
            decoded = parse_bencode(data)
            peers = decoded.get('peers')
            if isinstance(peers, bytes):
                return parse_peer_compact(peers)
            return []
        except Exception as e:
            # print error but continue
            print(f"[HTTPTracker] Error contacting {self.url}: {e}", flush=True)
            return []

class UDPTracker:
    PROTOCOL_ID = 0x41727101980  # per spec
    def __init__(self, url, info_hash, peer_id, port, left):
        self.url = url if isinstance(url, str) else (url.decode('utf-8') if isinstance(url, bytes) else url)
        parsed = urllib.parse.urlparse(self.url)
        self.host = parsed.hostname
        self.port = parsed.port or 80
        self.info_hash = info_hash
        self.peer_id = peer_id
        self.port_num = port
        self.left = left

    def fetch(self, timeout=5):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.settimeout(timeout)
        peers = []
        try:
            tx = random.getrandbits(32)
            # connect request: protocol_id(Q), action(I)=0, transaction_id(I)
            packet = struct.pack('!QII', self.PROTOCOL_ID, 0, tx)
            sock.sendto(packet, (self.host, self.port))
            resp, _ = sock.recvfrom(1024)
            if len(resp) < 16:
                return []
            action, rtx = struct.unpack('!II', resp[:8])
            if rtx != tx or action != 0:
                return []
            conn_id = struct.unpack('!Q', resp[8:16])[0]

            # announce
            tx2 = random.getrandbits(32)
            # action=1, announcement: conn_id(Q), action(I), tx(I), info_hash(20s), peer_id(20s),
            # downloaded(Q), left(Q), uploaded(Q), event(I), ip(I), key(I), num_want(I), port(H)
            # use num_want = -1 to accept default
            packet = struct.pack('!QII20s20sQQQIIIiH',
                                 conn_id, 1, tx2,
                                 self.info_hash, self.peer_id,
                                 0, self.left, 0,
                                 0, 0, random.getrandbits(32), -1, self.port_num)
            sock.sendto(packet, (self.host, self.port))
            resp2, _ = sock.recvfrom(4096)
            if len(resp2) < 20:
                return []
            # parse: action, transaction_id, interval, leechers, seeders, peers...
            action2, txr, interval, leechers, seeders = struct.unpack('!IIIII', resp2[:20])
            if txr != tx2 or action2 != 1:
                return []
            peer_data = resp2[20:]
            peers = parse_peer_compact(peer_data)
            return peers
        except Exception as e:
            print(f"[UDPTracker] Error {self.url}: {e}", flush=True)
            return []
        finally:
            sock.close()

# -----------------------------
# Utility: receive exact bytes with timeout handling
# -----------------------------

def receive_exact(sock, count):
    data = b''
    try:
        while len(data) < count:
            chunk = sock.recv(count - len(data))
            if not chunk:
                return None
            data += chunk
    except socket.timeout:
        return None
    except Exception:
        return None
    return data

# -----------------------------
# BitTorrent wire message constants
# -----------------------------

MSG_CHOKE = 0
MSG_UNCHOKE = 1
MSG_INTERESTED = 2
MSG_NOT_INTERESTED = 3
MSG_HAVE = 4
MSG_BITFIELD = 5
MSG_REQUEST = 6
MSG_PIECE = 7
MSG_CANCEL = 8

# -----------------------------
# Piece / Download manager
# -----------------------------

class DownloadManager:
    TIMEOUT = 10.0
    def __init__(self, torrent: TorrentFile, dest_dir):
        self.torrent = torrent
        self.dest = dest_dir
        self.piece_len = torrent.piece_length
        self.num_pieces = torrent.num_pieces
        self.total = torrent.total_length

        # state arrays
        self.completed = [False] * self.num_pieces
        self.buffers = [None] * self.num_pieces  # bytearray or None
        self.downloaded_map = [None] * self.num_pieces  # bytearray flags per byte
        self.reserved_time = [None] * self.num_pieces  # float timestamps per byte
        self.bytes_received = [0] * self.num_pieces
        self.available_peers = [set() for _ in range(self.num_pieces)]
        self.lock = threading.Lock()
        self.complete_event = threading.Event()

        # prepare file(s)
        self._prepare_files()

        # init buffers
        for i in range(self.num_pieces):
            size = self.piece_len if i < self.num_pieces - 1 else (self.total - self.piece_len * (self.num_pieces - 1))
            self.buffers[i] = bytearray(size)
            self.downloaded_map[i] = bytearray(size)  # 0/1
            self.reserved_time[i] = [0.0] * size

    def _prepare_files(self):
        if self.torrent.is_single:
            os.makedirs(self.dest, exist_ok=True)
            path = os.path.join(self.dest, self.torrent.name)
            dirn = os.path.dirname(path)
            if dirn:
                os.makedirs(dirn, exist_ok=True)
            # preallocate
            with open(path, 'wb') as f:
                f.truncate(self.torrent.total_length)
        else:
            base = os.path.join(self.dest, self.torrent.name)
            for rel, ln in self.torrent.files:
                full = os.path.join(base, rel)
                d = os.path.dirname(full)
                if d:
                    os.makedirs(d, exist_ok=True)
                with open(full, 'wb') as f:
                    f.truncate(ln)

    def store_block(self, piece_idx, offset, data: bytes):
        """Store a received block into the buffer. If piece completes and hash matches -> save to disk."""
        with self.lock:
            if self.completed[piece_idx]:
                return 0
            buf = self.buffers[piece_idx]
            downloaded = self.downloaded_map[piece_idx]
            reserved = self.reserved_time[piece_idx]
            piece_size = len(buf)
            if offset >= piece_size:
                return 0
            end = min(piece_size, offset + len(data))
            new = 0
            buf[offset:end] = data[:end - offset]
            for i in range(offset, end):
                if downloaded[i] == 0:
                    downloaded[i] = 1
                    new += 1
                reserved[i] = 0.0
            if new:
                self.bytes_received[piece_idx] += new
            # verify completion
            if self.bytes_received[piece_idx] >= piece_size:
                # verify hash
                if hashlib.sha1(bytes(buf)).digest() == self.torrent.piece_hashes[piece_idx]:
                    print(f"[piece] {piece_idx} verified, saving to disk", flush=True)
                    self._write_piece_to_disk(piece_idx, bytes(buf))
                    self.completed[piece_idx] = True
                    # free memory for buffer arrays to save RAM
                    self.buffers[piece_idx] = bytearray(0)
                    self.downloaded_map[piece_idx] = bytearray(0)
                    self.reserved_time[piece_idx] = []
                    # check complete
                    if all(self.completed):
                        self.complete_event.set()
                    return new
                else:
                    # hash mismatch: reset piece
                    print(f"[piece] {piece_idx} hash mismatch, resetting", flush=True)
                    size = piece_size
                    self.buffers[piece_idx] = bytearray(size)
                    self.downloaded_map[piece_idx] = bytearray(size)
                    self.reserved_time[piece_idx] = [0.0] * size
                    self.bytes_received[piece_idx] = 0
                    self.completed[piece_idx] = False
                    if self.complete_event.is_set():
                        self.complete_event.clear()
                    return 0
            return new

    def _write_piece_to_disk(self, piece_idx, data: bytes):
        """Write piece bytes to actual file(s), handling multi-file layout."""
        piece_off = piece_idx * self.piece_len
        remaining = len(data)
        pos = 0
        if self.torrent.is_single:
            path = os.path.join(self.dest, self.torrent.name)
            with open(path, 'r+b') as f:
                f.seek(piece_off)
                f.write(data)
            return

        base = os.path.join(self.dest, self.torrent.name)
        cur_off = piece_off
        for rel, ln in self.torrent.files:
            if cur_off >= ln:
                cur_off -= ln
                continue
            full = os.path.join(base, rel)
            write_here = min(remaining, ln - cur_off)
            with open(full, 'r+b') as f:
                f.seek(cur_off)
                f.write(data[pos:pos+write_here])
            remaining -= write_here
            pos += write_here
            cur_off = 0
            if remaining == 0:
                break

    def get_next_request(self, preferred_peer=None, block_size=16384):
        """Return (piece_idx, offset, length) to request, or None."""
        now = time.time()
        with self.lock:
            indices = list(range(self.num_pieces))
            # prefer pieces peer has
            if preferred_peer is not None:
                priority = [i for i in indices if (preferred_peer in self.available_peers[i]) and not self.completed[i]]
                rest = [i for i in indices if i not in priority and not self.completed[i]]
                search = priority + rest
            else:
                search = [i for i in indices if not self.completed[i]]
            for idx in search:
                piece_size = self.piece_len if idx < self.num_pieces - 1 else (self.total - self.piece_len * (self.num_pieces - 1))
                downloaded = self.downloaded_map[idx]
                reserved = self.reserved_time[idx]
                # find first un-downloaded byte not recently reserved
                start = None
                for j in range(piece_size):
                    if downloaded[j] == 0 and (reserved[j] == 0.0 or (now - reserved[j]) > self.TIMEOUT):
                        start = j
                        break
                if start is None:
                    continue
                length = min(block_size, piece_size - start)
                for k in range(start, start + length):
                    reserved[k] = now
                return idx, start, length
            return None

    def update_peer_has_piece(self, peer, piece_idx):
        with self.lock:
            if 0 <= piece_idx < self.num_pieces:
                self.available_peers[piece_idx].add(peer)

    def update_peer_bitfield(self, peer, pieces_set):
        with self.lock:
            for p in pieces_set:
                if 0 <= p < self.num_pieces:
                    self.available_peers[p].add(peer)

    def drop_peer(self, peer):
        with self.lock:
            for s in self.available_peers:
                s.discard(peer)

    def get_missing_count(self):
        with self.lock:
            return sum(1 for c in self.completed if not c)

    def is_complete(self):
        with self.lock:
            return all(self.completed)

    def clear_expired(self, timeout=None):
        if timeout is None:
            timeout = self.TIMEOUT
        now = time.time()
        with self.lock:
            for idx in range(self.num_pieces):
                if self.completed[idx]:
                    continue
                reserved = self.reserved_time[idx]
                for j in range(len(reserved)):
                    if reserved[j] != 0.0 and (now - reserved[j]) > timeout:
                        reserved[j] = 0.0

# -----------------------------
# Peer handler (connects to a remote peer or handles incoming)
# -----------------------------

def decode_bitfield(bits, total):
    have = set()
    for i in range(total):
        byte_pos = i // 8
        bit_pos = 7 - (i % 8)
        if byte_pos < len(bits) and (bits[byte_pos] & (1 << bit_pos)):
            have.add(i)
    return have

class PeerHandler(threading.Thread):
    def __init__(self, host, port, info_hash, peer_id, download_mgr, am_choking=True, max_inflight=4, is_incoming=False, sock=None):
        super().__init__(daemon=True)
        self.host = host
        self.port = port
        self.info_hash = info_hash
        self.peer_id = peer_id
        self.dm = download_mgr
        self.sock = sock
        self.active = True
        self.peer_choking = True
        self.am_choking = am_choking
        self.inflight = set()  # (piece, offset, len)
        self.max_inflight = max_inflight
        self.duplicate_blocks = 0
        self.is_incoming = is_incoming

    def run(self):
        try:
            if not self.sock:
                self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                self.sock.settimeout(8)
                self.sock.connect((self.host, self.port))
            self.sock.settimeout(5)
            # handshake
            proto = b'BitTorrent protocol'
            handshake = struct.pack('!B', len(proto)) + proto + b'\x00'*8 + self.info_hash + self.peer_id
            self.sock.sendall(handshake)
            resp = receive_exact(self.sock, 68)
            if not resp or len(resp) < 68:
                # bad handshake
                return
            if resp[28:48] != self.info_hash:
                # wrong torrent
                return

            # send interested
            self.send_interested()

            # Start a small requester thread
            requester = threading.Thread(target=self._request_loop, daemon=True)
            requester.start()

            # message loop
            while self.active and not self.dm.is_complete():
                hdr = receive_exact(self.sock, 4)
                if not hdr:
                    break
                msg_len = struct.unpack('!I', hdr)[0]
                if msg_len == 0:
                    # keep-alive
                    continue
                payload = receive_exact(self.sock, msg_len)
                if not payload:
                    break
                msg_type = payload[0]
                if msg_type == MSG_UNCHOKE:
                    self.peer_choking = False
                elif msg_type == MSG_CHOKE:
                    self.peer_choking = True
                elif msg_type == MSG_HAVE:
                    piece = struct.unpack('!I', payload[1:5])[0]
                    self.dm.update_peer_has_piece((self.host, self.port), piece)
                elif msg_type == MSG_BITFIELD:
                    bits = payload[1:]
                    have = decode_bitfield(bits, self.dm.num_pieces)
                    self.dm.update_peer_bitfield((self.host, self.port), have)
                elif msg_type == MSG_PIECE:
                    # parse piece
                    piece_idx = struct.unpack('!I', payload[1:5])[0]
                    offset = struct.unpack('!I', payload[5:9])[0]
                    block = payload[9:]
                    added = self.dm.store_block(piece_idx, offset, block)
                    if added == 0:
                        self.duplicate_blocks += 1
                        if self.duplicate_blocks > 32:
                            print(f"[peer] too many duplicates from {self.host}, disconnecting", flush=True)
                            break
                    # remove inflight that overlap
                    self._remove_inflight(piece_idx, offset, len(block))
                elif msg_type == MSG_REQUEST:
                    # remote is requesting a block from us (we may seed if we have piece)
                    piece_idx = struct.unpack('!I', payload[1:5])[0]
                    offset = struct.unpack('!I', payload[5:9])[0]
                    req_len = struct.unpack('!I', payload[9:13])[0]
                    # we only serve if we have the piece
                    if not self.dm.completed[piece_idx]:
                        continue
                    data = self.dm._read_piece_for_upload(piece_idx, offset, req_len)
                    if data is None:
                        continue
                    msg = struct.pack('!IBI', 9 + len(data), MSG_PIECE, piece_idx) + struct.pack('!I', offset) + data
                    try:
                        self.sock.sendall(msg)
                    except Exception:
                        break
                # other messages ignored for brevity
        except Exception:
            pass
        finally:
            try:
                self.sock.close()
            except Exception:
                pass
            self.dm.drop_peer((self.host, self.port))

    def _remove_inflight(self, piece_idx, offset, length):
        to_remove = []
        for req in list(self.inflight):
            p, o, l = req
            if p != piece_idx:
                continue
            # if ranges overlap -> remove
            if not (offset + length <= o or offset >= o + l):
                to_remove.append(req)
        for r in to_remove:
            self.inflight.discard(r)

    def send_interested(self):
        try:
            msg = struct.pack('!IB', 1, MSG_INTERESTED)
            self.sock.sendall(msg)
        except Exception:
            pass

    def _request_loop(self):
        """Thread that issues REQUEST messages when unchoked and capacity available."""
        try:
            while self.active and not self.dm.is_complete():
                if self.peer_choking:
                    time.sleep(0.5)
                    continue
                if len(self.inflight) >= self.max_inflight:
                    time.sleep(0.01)
                    continue
                req = self.dm.get_next_request(preferred_peer=(self.host, self.port))
                if not req:
                    time.sleep(0.1)
                    continue
                piece_idx, offset, length = req
                # record inflight
                self.inflight.add((piece_idx, offset, length))
                msg = struct.pack('!IBIII', 13, MSG_REQUEST, piece_idx, offset, length)
                try:
                    self.sock.sendall(msg)
                except Exception:
                    break
                time.sleep(0.005)
        except Exception:
            pass

# -----------------------------
# Add helper for reading piece for upload
# -----------------------------

def piece_read_from_disk(torrent: TorrentFile, dest_dir: str, piece_idx: int, piece_len: int):
    """Return piece bytes from disk (used for uploading to peers)."""
    piece_offset = piece_idx * torrent.piece_length
    remaining = piece_len
    result = bytearray()
    if torrent.is_single:
        path = os.path.join(dest_dir, torrent.name)
        with open(path, 'rb') as f:
            f.seek(piece_offset)
            result.extend(f.read(remaining))
        return bytes(result)
    base = os.path.join(dest_dir, torrent.name)
    cur = piece_offset
    for rel, ln in torrent.files:
        if cur >= ln:
            cur -= ln
            continue
        full = os.path.join(base, rel)
        with open(full, 'rb') as f:
            f.seek(cur)
            to_read = min(remaining, ln - cur)
            result.extend(f.read(to_read))
        remaining -= to_read
        cur = 0
        if remaining == 0:
            break
    return bytes(result)

# We'll monkeypatch this function onto DownloadManager later for upload support
DownloadManager._read_piece_for_upload = piece_read_from_disk

# -----------------------------
# Torrent client: tracker queries, listener, orchestrator
# -----------------------------

class TorrentClient:
    def __init__(self, torrent_path, port=6882, dest='output', max_peers=40):
        self.torrent = TorrentFile(torrent_path)
        self.port = port
        self.dest = dest
        self.peer_id = generate_peer_id()
        self.max_peers = max_peers
        self.download_mgr = DownloadManager(self.torrent, dest)
        self.tracker_list = []
        if self.torrent.announce:
            self.tracker_list.append(self.torrent.announce)
        for t in self.torrent.announce_list:
            self.tracker_list.append(t)
        # de-duplicate and ensure str
        seen = set()
        cleaned = []
        for t in self.tracker_list:
            s = t.decode('utf-8') if isinstance(t, bytes) else str(t)
            if s not in seen:
                seen.add(s)
                cleaned.append(s)
        self.tracker_list = cleaned
        self.active_peers = []
        self.peer_handlers = []
        self._listen_sock = None

    def query_trackers(self):
        peers = []
        for t in self.tracker_list:
            try:
                if t.startswith('udp:'):
                    tr = UDPTracker(t, self.torrent.info_hash, self.peer_id, self.port, self.torrent.total_length)
                    got = tr.fetch()
                    print(f"[tracker] {t} -> {len(got)} peers", flush=True)
                    peers.extend(got)
                elif t.startswith('http:') or t.startswith('https:'):
                    tr = HTTPTracker(t, self.torrent.info_hash, self.peer_id, self.port, self.torrent.total_length)
                    got = tr.fetch()
                    print(f"[tracker] {t} -> {len(got)} peers", flush=True)
                    peers.extend(got)
            except Exception as e:
                print(f"[tracker] error {t}: {e}", flush=True)
        # unique, filter out zero ip
        uniq = []
        seen = set()
        for ip, port in peers:
            if (ip, port) not in seen and ip != '0.0.0.0':
                seen.add((ip, port))
                uniq.append((ip, port))
        return uniq

    def start(self):
        print(f"Starting torrent: {self.torrent.name} size={self.torrent.total_length}", flush=True)
        # start background tasks
        threading.Thread(target=self._progress_monitor, daemon=True).start()
        threading.Thread(target=self._reservation_cleaner, daemon=True).start()
        threading.Thread(target=self._tracker_refresher, daemon=True).start()

        # listen for incoming peers
        threading.Thread(target=self._start_listener, daemon=True).start()
        # query trackers and connect
        peers = self.query_trackers()[:self.max_peers]
        print(f"Connecting to {len(peers)} peers", flush=True)
        for ip, port in peers:
            try:
                ph = PeerHandler(ip, port, self.torrent.info_hash, self.peer_id, self.download_mgr)
                ph.start()
                self.peer_handlers.append(ph)
                self.active_peers.append((ip, port))
            except Exception:
                pass
        # wait until complete
        try:
            self.download_mgr.complete_event.wait()
            print("Download complete!", flush=True)
            # once complete, remain as seeder: keep listener alive to serve requests
            print("Now seeding...", flush=True)
            while True:
                time.sleep(10)
        except KeyboardInterrupt:
            print("Interrupted by user, shutting down...", flush=True)
            self._shutdown()

    def _progress_monitor(self):
        prev_bytes = 0
        prev_time = time.time()
        while not self.download_mgr.complete_event.is_set():
            time.sleep(5)
            got = sum(self.download_mgr.bytes_received)
            now = time.time()
            dt = now - prev_time
            speed = (got - prev_bytes) / dt if dt > 0 else 0
            missing = self.download_mgr.get_missing_count()
            pct = (self.torrent.num_pieces - missing) / self.torrent.num_pieces * 100
            print(f"[progress] {pct:.2f}% - {missing} pieces missing - speed {speed/1024:.2f} KiB/s - peers {len(self.active_peers)}", flush=True)
            prev_bytes = got
            prev_time = now

    def _reservation_cleaner(self):
        while not self.download_mgr.complete_event.is_set():
            time.sleep(3)
            self.download_mgr.clear_expired()

    def _tracker_refresher(self):
        while not self.download_mgr.complete_event.is_set():
            time.sleep(30)
            peers = self.query_trackers()
            for ip, port in peers:
                if (ip, port) not in self.active_peers and len(self.active_peers) < self.max_peers:
                    try:
                        ph = PeerHandler(ip, port, self.torrent.info_hash, self.peer_id, self.download_mgr)
                        ph.start()
                        self.peer_handlers.append(ph)
                        self.active_peers.append((ip, port))
                    except Exception:
                        pass

    def _start_listener(self):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            s.bind(('', self.port))
            s.listen(8)
            self._listen_sock = s
            print(f"Listening for incoming peers on port {self.port}", flush=True)
            while True:
                conn, addr = s.accept()
                # handle handshake and spawn PeerHandler for this incoming socket
                threading.Thread(target=self._handle_incoming, args=(conn, addr), daemon=True).start()
        except Exception as e:
            print(f"[listener] error: {e}", flush=True)
        finally:
            try:
                s.close()
            except Exception:
                pass

    def _handle_incoming(self, conn, addr):
        try:
            conn.settimeout(8)
            hs = receive_exact(conn, 68)
            if not hs or len(hs) < 68:
                conn.close()
                return
            if hs[28:48] != self.torrent.info_hash:
                conn.close()
                return
            # send handshake back
            proto = b'BitTorrent protocol'
            resp = struct.pack('!B', len(proto)) + proto + b'\x00'*8 + self.torrent.info_hash + self.peer_id
            conn.sendall(resp)
            # now create a PeerHandler with this socket
            ph = PeerHandler(addr[0], addr[1], self.torrent.info_hash, self.peer_id, self.download_mgr, is_incoming=True, sock=conn)
            ph.start()
            self.peer_handlers.append(ph)
            self.active_peers.append((addr[0], addr[1]))
        except Exception:
            try:
                conn.close()
            except Exception:
                pass

    def _shutdown(self):
        for ph in self.peer_handlers:
            ph.active = False
            try:
                if ph.sock:
                    ph.sock.close()
            except Exception:
                pass
        if self._listen_sock:
            try:
                self._listen_sock.close()
            except Exception:
                pass

# -----------------------------
# Utility: generate peer id
# -----------------------------

def generate_peer_id():
    # -TCYYYY- + random hex
    return (b'-TC2025-' + ''.join(random.choice('0123456789abcdef') for _ in range(12)).encode())

# -----------------------------
# Add small helper to download manager for reading pieces (for upload)
# -----------------------------
# (Note: we already attached DownloadManager._read_piece_for_upload to disk-read function above.)

# -----------------------------
# CLI
# -----------------------------

def main():
    parser = argparse.ArgumentParser(description="Minimal educational BitTorrent client")
    parser.add_argument('torrent_file', help='path to .torrent file')
    parser.add_argument('--port', type=int, default=6882, help='listening port')
    parser.add_argument('--dest', default='output', help='destination directory')
    parser.add_argument('--max-peers', type=int, default=40, help='maximum outbound peers')
    args = parser.parse_args()

    client = TorrentClient(args.torrent_file, port=args.port, dest=args.dest, max_peers=args.max_peers)
    client.start()

if __name__ == '__main__':
    main()
