# Multi-Threaded HTTP Server (Python)

This project implements a multi-threaded HTTP server using low-level socket programming in Python.  
It supports concurrent clients, serves static HTML and binary files, handles JSON POST uploads, and includes security features such as host validation and path-traversal protection.

---

## Features

### 1. Server Configuration
- Default: `127.0.0.1:8080`
- Optional command-line arguments:
  ```
  python server.py [port] [host] [max_threads]
  ```

### 2. Thread Pool
- Fixed-size worker thread pool  
- Incoming connections placed in a queue when all threads are busy  
- Logs connection activity and thread pool usage

### 3. HTTP Handling
Supports:
- `GET` — serve HTML and download binary files  
- `POST` — accept `application/json` and save uploads under `resources/uploads/`  
- Other methods return `405 Method Not Allowed`

Request limits:
- Up to 8192 bytes header size  
- Up to 100 requests per persistent connection  

### 4. Static File Support
Files served from `resources/`:
- `.html` → rendered in browser  
- `.png`, `.jpg`, `.jpeg`, `.txt` → downloaded as binary  
- Unknown extensions → `415 Unsupported Media Type`

### 5. POST Uploads
- Only accepts `Content-Type: application/json`
- Saves file as `upload_<timestamp>_<id>.json`
- Responds with `201 Created` and JSON body

### 6. Security
- Host header validation (only accepts `localhost:<port>` / `127.0.0.1:<port>`)
- Path traversal protection (blocks `/../`, `%2e%2e/`, etc.)
- Safe file path enforcement  
- Returns:
  - `400 Bad Request`  
  - `403 Forbidden`  
  - `404 Not Found`  
  - `415 Unsupported Media Type`  

### 7. Connection Management
- HTTP/1.1 keep-alive enabled  
- Timeout: 30 seconds  
- Max 100 requests per connection  

---

## Directory Structure

```
project/
├── server.py
└── resources/
    ├── index.html
    ├── about.html
    ├── contact.html
    ├── sample.txt
    ├── logo.png
    ├── photo.jpg
    └── uploads/
```

---

## Running the Server

Default:
```
python server.py
```

Custom:
```
python server.py 9000 0.0.0.0 20
```

Open in browser:
```
http://127.0.0.1:8080/
```

---

## Testing

### GET
```
http://127.0.0.1:8080/index.html
http://127.0.0.1:8080/logo.png
```

### POST
```
curl -X POST http://127.0.0.1:8080/upload \
     -H "Content-Type: application/json" \
     -d "{\"name\": \"test\"}"
```

---

## Notes
- Browsers normalize traversal attempts (like `/../`), so use `curl` to test path traversal.
- Ensure the `resources/uploads/` folder exists before running.

