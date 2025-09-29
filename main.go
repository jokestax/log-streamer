package main

import (
	"bufio"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/gorilla/mux"
)

// Client represents an SSE client
type Client struct {
	writer http.ResponseWriter
	send   chan string
	hub    *Hub
	id     string
}

// Hub maintains active clients and broadcasts messages
type Hub struct {
	clients    map[*Client]bool
	broadcast  chan string
	register   chan *Client
	unregister chan *Client
	mu         sync.RWMutex
}

// NewHub creates a new Hub
func NewHub() *Hub {
	return &Hub{
		clients:    make(map[*Client]bool),
		broadcast:  make(chan string, 256),
		register:   make(chan *Client),
		unregister: make(chan *Client),
	}
}

// Run starts the hub
func (h *Hub) run() {
	for {
		select {
		case client := <-h.register:
			h.mu.Lock()
			h.clients[client] = true
			h.mu.Unlock()
			log.Printf("Client %s registered. Total clients: %d", client.id, len(h.clients))

		case client := <-h.unregister:
			h.mu.Lock()
			if _, ok := h.clients[client]; ok {
				delete(h.clients, client)
				close(client.send)
			}
			h.mu.Unlock()
			log.Printf("Client %s unregistered. Total clients: %d", client.id, len(h.clients))

		case message := <-h.broadcast:
			h.mu.RLock()
			for client := range h.clients {
				select {
				case client.send <- message:
				default:
					// Client's send channel is blocked, remove it
					delete(h.clients, client)
					close(client.send)
				}
			}
			h.mu.RUnlock()
		}
	}
}

// writePump handles writing SSE messages to the client
func (c *Client) writePump(ctx <-chan struct{}) {
	defer func() {
		log.Printf("Client %s writePump exiting", c.id)
		c.hub.unregister <- c
	}()

	// Set up flusher for SSE
	flusher, ok := c.writer.(http.Flusher)
	if !ok {
		log.Printf("Client %s: streaming unsupported", c.id)
		return
	}

	log.Printf("Client %s: starting SSE stream", c.id)

	// Send initial connection message
	if _, err := fmt.Fprintf(c.writer, "data: Connected to logs\n\n"); err != nil {
		log.Printf("Client %s: error sending initial message: %v", c.id, err)
		return
	}
	flusher.Flush()

	// Keep-alive ticker (helps detect disconnections)
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case message, ok := <-c.send:
			if !ok {
				log.Printf("Client %s: send channel closed", c.id)
				return
			}
			// Send SSE formatted message
			if _, err := fmt.Fprintf(c.writer, "data: %s\n\n", message); err != nil {
				log.Printf("Client %s: error sending message: %v", c.id, err)
				return
			}
			flusher.Flush()

		case <-ticker.C:
			// Send heartbeat to detect client disconnection
			if _, err := fmt.Fprintf(c.writer, ": heartbeat\n\n"); err != nil {
				log.Printf("Client %s: error sending heartbeat, client likely disconnected: %v", c.id, err)
				return
			}
			flusher.Flush()

		case <-ctx:
			log.Printf("Client %s: context cancelled", c.id)
			return
		}
	}
}

func isValidClusterName(name string) bool {
	matched, _ := regexp.MatchString(`^[a-zA-Z0-9_-]+$`, name)
	return matched
}

// tailFile watches a log file and broadcasts new lines
func tailFile(filePath string, hub *Hub) {
	// Watch for file changes
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		log.Printf("Error creating watcher: %v", err)
		return
	}
	defer watcher.Close()

	err = watcher.Add(filePath)
	if err != nil {
		log.Printf("Error watching file %s: %v", filePath, err)
		return
	}

	// Open file for tailing and seek to end
	file, err := os.Open(filePath)
	if err != nil {
		log.Printf("Error opening file for tailing %s: %v", filePath, err)
		return
	}
	defer file.Close()

	// Seek to end of file to only catch new entries
	file.Seek(0, 2)

	for {
		select {
		case event, ok := <-watcher.Events:
			if !ok {
				return
			}
			if event.Op&fsnotify.Write == fsnotify.Write {
				scanner := bufio.NewScanner(file)
				for scanner.Scan() {
					hub.broadcast <- scanner.Text()
				}
			}
		case err, ok := <-watcher.Errors:
			if !ok {
				return
			}
			log.Printf("Watcher error: %v", err)
		}
	}
}

// sendHistoricalLogs sends all existing log lines to a specific client
func sendHistoricalLogs(client *Client, filePath string) {
	file, err := os.Open(filePath)
	if err != nil {
		log.Printf("Error opening file %s for historical logs: %v", filePath, err)
		return
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	buf := make([]byte, 0, 64*1024)
	scanner.Buffer(buf, 1024*1024)
	lineCount := 0
	for scanner.Scan() {
		select {
		case client.send <- scanner.Text():
			lineCount++
		default:
			log.Printf("Client %s send buffer full while sending historical logs", client.id)
			return
		}
	}

	if lineCount > 0 {
		// Send a separator message to distinguish historical from live logs
		select {
		case client.send <- fmt.Sprintf("--- End of historical logs (%d lines) - Live logs will appear below ---", lineCount):
		default:
		}
	}
}

// SSE handler
func sseHandler(hubs map[string]*Hub) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		log.Printf("SSE request from %s for %s", r.RemoteAddr, r.URL.Path)

		vars := mux.Vars(r)
		clusterName := vars["clusterName"]

		// Validate cluster name
		if !isValidClusterName(clusterName) {
			log.Printf("Invalid cluster name: %s", clusterName)
			http.Error(w, "Invalid cluster name", http.StatusBadRequest)
			return
		}

		// Check if log file exists
		logPath := filepath.Join("/logs", clusterName)
		if _, err := os.Stat(logPath); os.IsNotExist(err) {
			log.Printf("Log file not found: %s", logPath)
			http.Error(w, fmt.Sprintf("Log file not found: %s", logPath), http.StatusNotFound)
			return
		}

		log.Printf("Log file found: %s", logPath)

		// Set SSE headers
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Headers", "Cache-Control")

		// Get or create hub for this cluster
		hub, exists := hubs[clusterName]
		if !exists {
			log.Printf("Creating new hub for cluster: %s", clusterName)
			hub = NewHub()
			hubs[clusterName] = hub
			go hub.run()
			go tailFile(logPath, hub)
		} else {
			log.Printf("Using existing hub for cluster: %s", clusterName)
		}

		// Create new client
		clientID := fmt.Sprintf("%s-%d", r.RemoteAddr, time.Now().UnixNano())
		client := &Client{
			writer: w,
			send:   make(chan string, 256),
			hub:    hub,
			id:     clientID,
		}

		log.Printf("Created client: %s", clientID)

		// Register client
		hub.register <- client

		// Send historical logs to this specific client
		go sendHistoricalLogs(client, logPath)

		// Create context for cancellation
		ctx := r.Context()
		done := make(chan struct{})
		go func() {
			<-ctx.Done()
			close(done)
		}()

		// Start the write pump (blocks until client disconnects)
		client.writePump(done)

		log.Printf("SSE handler exiting for client: %s", clientID)
	}
}

func main() {
	// Create logs directory if it doesn't exist
	if _, err := os.Stat("/logs"); err != nil {
		log.Fatal("Failed to create logs directory:", err)
	}

	// Store hubs for each cluster
	hubs := make(map[string]*Hub)

	router := mux.NewRouter()

	// SSE endpoint
	router.HandleFunc("/logs/{clusterName}", sseHandler(hubs))

	// Health check endpoint
	router.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprintln(w, "OK")
	}).Methods("GET")

	// Serve HTML page with SSE client
	router.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		html := `
<!DOCTYPE html>
<html>
<head>
    <title>SSE Log Streamer</title>
    <style>
        body { font-family: Arial, sans-serif; margin: 20px; }
        #logs { 
            border: 1px solid #ccc; 
            height: 400px; 
            overflow-y: scroll; 
            padding: 10px; 
            margin: 10px 0; 
            background: #f9f9f9;
            font-family: monospace;
            white-space: pre-wrap;
        }
        .controls { margin: 10px 0; }
        input, button { padding: 8px; margin: 5px; }
        .status { 
            padding: 5px; 
            border-radius: 3px; 
            display: inline-block; 
            margin: 5px;
        }
        .connected { background: #d4edda; color: #155724; }
        .disconnected { background: #f8d7da; color: #721c24; }
        .connecting { background: #fff3cd; color: #856404; }
    </style>
</head>
<body>
    <h1>SSE Log Stream Viewer</h1>
    
    <div class="controls">
        <input type="text" id="clusterName" placeholder="Enter cluster name" />
        <button onclick="connect()">Connect</button>
        <button onclick="disconnect()">Disconnect</button>
        <button onclick="clearLogs()">Clear</button>
    </div>
    
    <div id="status" class="status disconnected">Disconnected</div>
    <div id="logs"></div>
    
    <script>
        let eventSource = null;
        const logsDiv = document.getElementById('logs');
        const statusDiv = document.getElementById('status');
        
        function updateStatus(message, status) {
            statusDiv.textContent = message;
            statusDiv.className = 'status ' + status;
        }
        
        function connect() {
            const clusterName = document.getElementById('clusterName').value.trim();
            if (!clusterName) {
                alert('Please enter a cluster name');
                return;
            }
            
            if (eventSource) {
                eventSource.close();
            }
            
            updateStatus('Connecting...', 'connecting');
            
            eventSource = new EventSource('/logs/' + clusterName);
            
            eventSource.onopen = function(event) {
                updateStatus('Connected to ' + clusterName, 'connected');
                console.log('SSE connection opened');
            };
            
            eventSource.onmessage = function(event) {
                const logLine = document.createElement('div');
                logLine.textContent = new Date().toISOString() + ' | ' + event.data;
                logsDiv.appendChild(logLine);
                logsDiv.scrollTop = logsDiv.scrollHeight;
            };
            
            eventSource.onerror = function(event) {
                console.error('SSE error details:', {
                    readyState: eventSource.readyState,
                    url: eventSource.url,
                    event: event
                });
                
                if (eventSource.readyState === EventSource.CLOSED) {
                    updateStatus('Connection closed', 'disconnected');
                } else if (eventSource.readyState === EventSource.CONNECTING) {
                    updateStatus('Reconnecting...', 'connecting');
                } else {
                    updateStatus('Connection error', 'disconnected');
                }
            };
        }
        
        function disconnect() {
            if (eventSource) {
                eventSource.close();
                eventSource = null;
                updateStatus('Disconnected', 'disconnected');
            }
        }
        
        function clearLogs() {
            logsDiv.innerHTML = '';
        }
        
        // Handle Enter key in input field
        document.getElementById('clusterName').addEventListener('keypress', function(e) {
            if (e.key === 'Enter') {
                connect();
            }
        });
        
        // Cleanup on page unload
        window.addEventListener('beforeunload', function() {
            if (eventSource) {
                eventSource.close();
            }
        });
    </script>
</body>
</html>
		`
		w.Header().Set("Content-Type", "text/html")
		fmt.Fprint(w, html)
	}).Methods("GET")

	log.Printf("SSE server starting on :9090")
	log.Printf("SSE endpoint: http://localhost:9090/logs/<cluster-name>")
	log.Printf("Web interface: http://localhost:9090/")

	if err := http.ListenAndServe(":9090", router); err != nil {
		log.Fatal("Server failed to start:", err)
	}
}
