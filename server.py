#!/usr/bin/env python3
"""
Multi-threaded HTTP Server (cleaned, minimal refactor)
Features: Multi-threading, Binary transfers, JSON POST, Security, Keep-Alive
Usage: python server.py [port] [host] [max_threads]
"""
import socket
import threading
import os
import sys
import json
import time
import hashlib
import queue
import signal
from datetime import datetime, timezone
from urllib.parse import unquote

class HTTPServer:
    def __init__(self, host: str = '127.0.0.1', port: int = 8080, max_threads: int = 10):
        self.host = host
        self.port = int(port)
        self.max_threads = int(max_threads)

        self.server_socket = None
        self.running = False

        self.connection_queue = queue.Queue()
        self.worker_threads = []          
        self.total_requests = 0
        self.active_threads = 0
        self.stats_lock = threading.Lock()

        self.server_name = "Multi-threaded HTTP Server"

        base_dir = os.path.dirname(__file__)
        self.resources_dir = os.path.join(base_dir, 'resources')
        self.uploads_dir = os.path.join(self.resources_dir, 'uploads')
        os.makedirs(self.uploads_dir, exist_ok=True)

        # Valid Host header values (case-insensitive compare)
        self.valid_hosts = {
            f'{self.host}:{self.port}',
            f'localhost:{self.port}',
            f'127.0.0.1:{self.port}',
        }

        # Register signals
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

    def log(self, msg: str, tid: int = None) -> None:
        ts = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        prefix = f" [Thread-{tid}]" if tid is not None else ""
        print(f"[{ts}]{prefix} {msg}")

    def _signal_handler(self, signum, frame):
        self.log("Shutdown signal received")
        self.stop_server()
        sys.exit(0)

    def start_server(self) -> None:
        try:
            self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.server_socket.bind((self.host, self.port))
            self.server_socket.listen(50)
            self.running = True

            self.log(f"HTTP Server started on http://{self.host}:{self.port}")
            self.log(f"Thread pool size: {self.max_threads}, Serving from '{self.resources_dir}'")
            self.log("Press Ctrl+C to stop")

            for i in range(self.max_threads):
                t = threading.Thread(target=self._worker_thread, args=(i + 1,), daemon=True)
                t.start()
                self.worker_threads.append(t)

            # Accept loop
            self._accept_connections()
        except Exception as e:
            self.log(f"Server error: {e}")
            self.stop_server()

    def stop_server(self) -> None:
        self.log("Stopping server...")
        self.running = False
        if self.server_socket:
            try:
                self.server_socket.close()
            except Exception:
                pass
        self.log("Waiting for worker threads to finish...")
        for t in self.worker_threads:
            t.join(timeout=2.0)
        self.log("Server stopped")

    def _accept_connections(self) -> None:
        while self.running:
            try:
                client_socket, client_addr = self.server_socket.accept()

                if self.connection_queue.qsize() >= self.max_threads * 2:
                    self.log(f"Thread pool saturated, queuing {client_addr[0]}:{client_addr[1]}")

                self.connection_queue.put((client_socket, client_addr))

                if self.connection_queue.qsize() % 10 == 0 and self.connection_queue.qsize() > 0:
                    self.log(f"Thread pool: {self.active_threads}/{self.max_threads} active")

            except OSError:
                if self.running:
                    self.log("Connection accept error")
                break

    def _worker_thread(self, tid: int) -> None:
        while self.running:
            try:
                try:
                    client_socket, client_addr = self.connection_queue.get(timeout=1.0)
                except queue.Empty:
                    continue

                with self.stats_lock:
                    self.active_threads += 1

                try:
                    self._handle_client_connection(client_socket, client_addr, tid)
                finally:
                    self.connection_queue.task_done()
                    with self.stats_lock:
                        self.active_threads -= 1

            except Exception as e:
                self.log(f"Worker thread error: {e}", tid)

    def _handle_client_connection(self, client_socket: socket.socket, client_addr, tid: int) -> None:
        req_count = 0
        max_requests_per_conn = 100
        try:
            self.log(f"Connection from {client_addr[0]}:{client_addr[1]}", tid)
            client_socket.settimeout(30.0)  #timeout

            while req_count < max_requests_per_conn and self.running:
                try:
                    data = client_socket.recv(8192)
                    if not data:
                        break

                    keep_alive = self._handle_http_request(data, client_socket, client_addr, tid)
                    req_count += 1
                    if not keep_alive:
                        break

                except (socket.timeout, ConnectionResetError) as e:
                    self.log(f"Connection {type(e).__name__} from {client_addr[0]}", tid)
                    break

        except Exception as e:
            self.log(f"Connection error {client_addr[0]}: {e}", tid)
        finally:
            try:
                client_socket.close()
            except Exception:
                pass
            self.log(f"Closed {client_addr[0]}:{client_addr[1]} ({req_count} requests)", tid)

    def _handle_http_request(self, raw_data: bytes, client_socket: socket.socket, client_addr, tid: int) -> bool:
        try:
            req_text = raw_data.decode('utf-8', errors='ignore')
            req = self._parse_http_request(req_text)
            if not req:
                self._send_error_response(client_socket, 400, "Bad Request", "Malformed request")
                return False

            self.log(f"Request: {req['method']} {req['path']} {req['version']}", tid)
            with self.stats_lock:
                self.total_requests += 1

            if not self._validate_host_header(req.get('headers', {})):
                self.log(f"Invalid Host: {req.get('headers', {}).get('host', 'missing')}", tid)
                self._send_error_response(client_socket, 403, "Forbidden", "Invalid Host header")
                return False

            if req['method'] == 'GET':
                keep_alive = self._handle_get_request(req, client_socket, tid)

            elif req['method'] == 'POST':
                content_length = int(req['headers'].get('content-length', 0))
                header_end = raw_data.find(b"\r\n\r\n")
                if header_end != -1:
                    body_bytes = raw_data[header_end + 4:]
                else:
                    body_bytes = b""
                while len(body_bytes) < content_length:
                    more = client_socket.recv(8192)
                    if not more:
                        break
                    body_bytes += more
                body = body_bytes[:content_length].decode('utf-8', errors='ignore')
                keep_alive = self._handle_post_request(req, body, client_socket, tid)

            else:
                self._send_error_response(client_socket, 405, "Method Not Allowed", f"Method {req['method']} not supported")
                return False

            explicit_conn = req.get('headers', {}).get('connection', '').lower()
            if explicit_conn == 'close':
                return False

            if req.get('version') == 'HTTP/1.0':
                return explicit_conn == 'keep-alive'
            return keep_alive

        except Exception as e:
            self.log(f"Request error: {e}", tid)
            self._send_error_response(client_socket, 500, "Internal Server Error", "Server error")
            return False
    
    def _parse_http_request(self, text: str):
        try:
            lines = text.split('\r\n')
            if not lines:
                return None

            first = lines[0].strip()
            parts = first.split(' ')
            if len(parts) != 3:
                return None
            method, path, version = parts
            headers = {}
            for line in lines[1:]:
                if line == '':
                    break
                if ':' in line:
                    k, v = line.split(':', 1)
                    headers[k.strip().lower()] = v.strip()

            return {
                'method': method,
                'path': unquote(path),
                'version': version,
                'headers': headers
            }
        except Exception:
            return None

    def _get_request_body(self, raw_data: bytes, headers: dict) -> str:
        try:
            delimiter = b"\r\n\r\n"
            idx = raw_data.find(delimiter)
            if idx == -1:
                return ""
            body_bytes = raw_data[idx + len(delimiter):]
            return body_bytes.decode('utf-8', errors='ignore')
        except Exception:
            return ""

    def _validate_host_header(self, headers: dict) -> bool:
        host = headers.get('host', '').lower()
        host = headers.get('host', '').strip().lower()
        return host in {h.lower() for h in self.valid_hosts}

    def _is_path_traversal_attempt(self, path: str) -> bool:
        normalized = os.path.normpath(path)
        dangerous = ['../', '..\\', '/..', '\\..']
        low = path.lower()
        if any(p in low for p in dangerous):
            return True
        if normalized.startswith('..'):
            return True
        if os.path.isabs(path):
            return True
        return False

    def _is_safe_path(self, file_path: str) -> bool:
        try:
            return os.path.realpath(file_path).startswith(os.path.realpath(self.resources_dir))
        except Exception:
            return False

    def _handle_get_request(self, req: dict, client_socket: socket.socket, tid: int) -> bool:
        path = req['path'] or '/'
        if path in ('', '/'):
            path = '/index.html'
        if path.startswith('/'):
            path = path[1:]

        if self._is_path_traversal_attempt(path):
            self._send_error_response(client_socket, 403, "Forbidden", "Path traversal blocked")
            return False

        file_path = os.path.join(self.resources_dir, path)

        if not os.path.exists(file_path) or not self._is_safe_path(file_path):
            self.log(f"File not found: {path}", tid)
            self._send_error_response(client_socket, 404, "Not Found", "Resource not found")
            return True

        _, ext = os.path.splitext(path)
        ext = ext.lower()

        if ext == '.html':
            return self._serve_html_file(file_path, client_socket, tid, req)
        elif ext in ('.png', '.jpg', '.jpeg', '.txt'):
            return self._serve_binary_file(file_path, client_socket, tid, req)
        else:
            self._send_error_response(client_socket, 415, "Unsupported Media Type", f"File type {ext} not supported")
            return True
    
    def _serve_html_file(self, file_path: str, client_socket: socket.socket, tid: int, req: dict) -> bool:
        try:
            with open(file_path, 'r', encoding='utf-8') as f:
                content = f.read()

            content_bytes = content.encode('utf-8')
            version = req.get('version', 'HTTP/1.1')

            conn_header = "keep-alive" if version == 'HTTP/1.1' else "close"

            headers = [
                f"{version} 200 OK",
                "Content-Type: text/html; charset=utf-8",
                f"Content-Length: {len(content_bytes)}",
                f"Date: {self._get_http_date()}",
                f"Server: {self.server_name}",
                f"Connection: {conn_header}"
            ]

            if conn_header == "keep-alive":
                headers.append("Keep-Alive: timeout=30, max=100")

            response = ("\r\n".join(headers) + "\r\n\r\n").encode('utf-8') + content_bytes
            client_socket.sendall(response)

            self.log(f"Served HTML: {os.path.basename(file_path)} ({len(content_bytes)} bytes)", tid)
            return conn_header.lower() == "keep-alive"

        except Exception as e:
            self.log(f"HTML serve error {file_path}: {e}", tid)
            self._send_error_response(client_socket, 500, "Internal Server Error", "File read error")
            return False

    def _serve_binary_file(self, file_path: str, client_socket: socket.socket, tid: int, req: dict) -> bool:
        try:
            file_size = os.path.getsize(file_path)
            filename = os.path.basename(file_path)
            version = req.get('version', 'HTTP/1.1')

            conn_header = "keep-alive" if version == 'HTTP/1.1' else "close"

            headers = [
                f"{version} 200 OK",
                "Content-Type: application/octet-stream",
                f"Content-Length: {file_size}",
                f"Content-Disposition: attachment; filename=\"{filename}\"",
                f"Date: {self._get_http_date()}",
                f"Server: {self.server_name}",
                f"Connection: {conn_header}"
            ]

            if conn_header == "keep-alive":
                headers.append("Keep-Alive: timeout=30, max=100")

            client_socket.sendall(("\r\n".join(headers) + "\r\n\r\n").encode('utf-8'))

            self.log(f"Sending binary: {filename} ({file_size} bytes)", tid)

            bytes_sent = 0
            with open(file_path, 'rb') as f:
                while True:
                    chunk = f.read(8192)
                    if not chunk:
                        break
                    client_socket.sendall(chunk)
                    bytes_sent += len(chunk)

            self.log(f"Sent {bytes_sent} bytes, Connection: {conn_header}", tid)
            return conn_header.lower() == "keep-alive"

        except Exception as e:
            self.log(f"Binary serve error {file_path}: {e}", tid)
            self._send_error_response(client_socket, 500, "Internal Server Error", "File read error")
            return False

    def _handle_post_request(self, req: dict, body: str, client_socket: socket.socket, tid: int) -> bool:
        try:
            if req.get('headers', {}).get('content-type', '') != 'application/json':
                self._send_error_response(client_socket, 415, "Unsupported Media Type", "Only application/json supported")
                return True

            try:
                json_data = json.loads(body)
            except json.JSONDecodeError:
                self._send_error_response(client_socket, 400, "Bad Request", "Invalid JSON")
                return True

            ts = datetime.now().strftime('%Y%m%d_%H%M%S')
            rid = hashlib.md5(str(time.time()).encode()).hexdigest()[:4]
            filename = f"upload_{ts}_{rid}.json"
            filepath = os.path.join(self.uploads_dir, filename)

            with open(filepath, 'w', encoding='utf-8') as f:
                json.dump(json_data, f, indent=2)

            response_obj = {
                "status": "success",
                "message": "File created successfully",
                "filepath": f"/uploads/{filename}"
            }

            response_body = json.dumps(response_obj, indent=2).encode('utf-8')
            version = req.get('version', 'HTTP/1.1')

            conn_header = "keep-alive" if version == 'HTTP/1.1' else "close"

            headers = [
                f"{version} 201 Created",
                "Content-Type: application/json",
                f"Content-Length: {len(response_body)}",
                f"Date: {self._get_http_date()}",
                f"Server: {self.server_name}",
                f"Connection: {conn_header}"
            ]

            if conn_header == "keep-alive":
                headers.append("Keep-Alive: timeout=30, max=100")

            full_response = ("\r\n".join(headers) + "\r\n\r\n").encode('utf-8') + response_body
            client_socket.sendall(full_response)

            self.log(f"JSON uploaded: {filename}", tid)
            return conn_header.lower() == "keep-alive"

        except Exception as e:
            self.log(f"POST error: {e}", tid)
            self._send_error_response(client_socket, 500, "Internal Server Error", "Processing error")
            return False

    def _send_error_response(self, client_socket: socket.socket, code: int, status: str, msg: str) -> None:
        try:
            html = (
                "<!DOCTYPE html><html><head><title>{code} {status}</title>"
                "<style>body{{font-family:Arial,sans-serif;margin:40px}}h1{{color:#d32f2f}}"
                ".error-info{{background:#f5f5f5;padding:20px;border-radius:4px}}</style></head>"
                "<body><h1>{code} {status}</h1><div class=\"error-info\"><p>{msg}</p>"
                "<p><em>Server: {server}</em></p></div></body></html>"
            ).format(code=code, status=status, msg=msg, server=self.server_name)

            content = html.encode('utf-8')
            headers = [
                f"HTTP/1.1 {code} {status}",
                "Content-Type: text/html; charset=utf-8",
                f"Content-Length: {len(content)}",
                f"Date: {self._get_http_date()}",
                f"Server: {self.server_name}",
                "Connection: close"
            ]
            response = ("\r\n".join(headers) + "\r\n\r\n").encode('utf-8') + content
            client_socket.sendall(response)
        except Exception:
            pass

    def _get_http_date(self) -> str:
        return datetime.now(timezone.utc).strftime('%a, %d %b %Y %H:%M:%S GMT')

def parse_args():
    argc = len(sys.argv)
    if argc == 1:
        return '127.0.0.1', 8080, 10
    elif argc == 2:
        return '127.0.0.1', int(sys.argv[1]), 10
    elif argc == 3:
        return sys.argv[2], int(sys.argv[1]), 10
    elif argc == 4:
        return sys.argv[2], int(sys.argv[1]), int(sys.argv[3])
    else:
        print("Usage: python server.py [port] [host] [max_threads]")
        sys.exit(1)


if __name__ == "__main__":
    try:
        host, port, max_threads = parse_args()
        server = HTTPServer(host, port, max_threads)
        server.start_server()
    except KeyboardInterrupt:
        print("\nShutdown requested by user")
    except Exception as e:
        print(f"Server error: {e}")
        sys.exit(1)