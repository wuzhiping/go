// Project: golang-nats-temporal-worker (supports rpc_metadata)
// Automatic registration, retry every 5s, AuditFlow, NATS/Temporal config including gRPC metadata.

package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"io/ioutil"
	"net/http"
	"os"
	"os/user"
	"path/filepath"
	"runtime"
	"sync"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/shirou/gopsutil/cpu"
	"github.com/shirou/gopsutil/disk"
	"github.com/shirou/gopsutil/host"
	"github.com/shirou/gopsutil/mem"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	//"google.golang.org/grpc/metadata"
)

type TemporalInfo struct {
	Addr      string            `json:"addr"`
	Namespace string            `json:"namespace"`
	TaskQueue string            `json:"task_queue"`
	RPCMeta   map[string]string `json:"rpc_metadata"`
}

type NatsInfo struct {
	Addr     string `json:"addr"`
	User     string `json:"user"`
	Password string `json:"password"`
}

type Credentials struct {
	Temporal TemporalInfo `json:"temporal"`
	Nats     NatsInfo     `json:"nats"`
}

var creds *Credentials
var (
	statusMu sync.RWMutex
	status   = "idle"
)

func setStatus(s string) {
	statusMu.Lock()
	status = s
	statusMu.Unlock()
}

func getStatus() string {
	statusMu.RLock()
	defer statusMu.RUnlock()
	return status
}

func readDeviceUUID() (string, error) {
        switch runtime.GOOS {
        case "linux", "darwin":
                if b, err := ioutil.ReadFile("/etc/machine-id"); err == nil {
                        return strings.TrimSpace(string(b)), nil // ← 这里
                }
        }
        dir := defaultStorageDir()
        idFile := filepath.Join(dir, "device_uuid")
        if b, err := ioutil.ReadFile(idFile); err == nil {
                return strings.TrimSpace(string(b)), nil // ← 这里
        }
        uuid := fmt.Sprintf("%d", time.Now().UnixNano())
        _ = os.MkdirAll(dir, 0700)
        _ = ioutil.WriteFile(idFile, []byte(uuid), 0600)
        return uuid, nil
}

func defaultStorageDir() string {
	usr, _ := user.Current()
	if usr != nil {
		return filepath.Join(usr.HomeDir, ".worker_client")
	}
	return "."
}

func webHandler(regServer string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		io.WriteString(w, indexHTML)
	})
	mux.HandleFunc("/api/status", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]string{"status": getStatus()})
	})
	mux.HandleFunc("/api/register", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if err := performRegistration(regServer); err != nil {
			w.WriteHeader(http.StatusBadGateway)
			json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
			return
		}
		json.NewEncoder(w).Encode(map[string]string{"ok": "registered"})
	})
	return mux
}

func performRegistration(regServer string) error {
	setStatus("requesting_registration")
	deviceUUID, _ := readDeviceUUID()
	url := fmt.Sprintf("%s?uuid=%s", regServer, deviceUUID)
	client := &http.Client{Timeout: 20 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		setStatus("registration_failed")
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		setStatus("registration_failed")
		b, _ := ioutil.ReadAll(resp.Body)
		return fmt.Errorf("server returned %d: %s", resp.StatusCode, string(b))
	}
	var c Credentials
	if err := json.NewDecoder(resp.Body).Decode(&c); err != nil {
		setStatus("registration_failed")
		return err
	}
	creds = &c

	go func() {
		setStatus("starting_worker")
		if err := connectAndStartWorker(); err != nil {
			setStatus("worker_error: " + err.Error())
			return
		}
		setStatus("worker_running")
	}()
	return nil
}



func connectAndStartWorker() error {
	if creds == nil {
		return fmt.Errorf("no credentials in memory")
	}

	// NATS
	nc, err := nats.Connect(creds.Nats.Addr, nats.UserInfo(creds.Nats.User, creds.Nats.Password))
	if err != nil {
		setStatus("nats_connect_failed")
		return fmt.Errorf("nats connect: %w", err)
	}
	defer nc.Close()
	setStatus("nats_connected")
	fmt.Println("NATS connected to", creds.Nats.Addr)

	// Temporal client
	c, err := client.Dial(client.Options{
		HostPort:  creds.Temporal.Addr,
		Namespace: creds.Temporal.Namespace,
		// gRPC metadata can be added per-activity/workflow context if needed
	})
	if err != nil {
		setStatus("temporal_dial_failed")
		return fmt.Errorf("temporal dial: %w", err)
	}
	setStatus("temporal_connected")
	fmt.Println("Temporal client connected to", creds.Temporal.Addr)

	w := worker.New(c, creds.Temporal.TaskQueue, worker.Options{})
	w.RegisterActivity(SampleActivity)
	w.RegisterWorkflow(SampleWorkflow)
	w.RegisterWorkflow(AuditFlow)
	w.RegisterActivity(AuditActivity)

	go func() {
		fmt.Println("Worker starting on task queue", creds.Temporal.TaskQueue)
		setStatus("worker_starting")

		// Run() 阻塞启动 worker
		if err := w.Run(nil); err != nil {
			setStatus("worker_failed: " + err.Error())
			fmt.Println("Worker failed to start:", err)
			return
		}

		setStatus("worker_running")
		fmt.Println("Worker running")

		setStatus("worker_stopped")
		fmt.Println("Worker stopped")
	}()

	return nil
}


func SampleWorkflow(ctx workflow.Context) (string, error) {
	return "ok", nil
}
func SampleActivity(ctx context.Context) (string, error) {
	return "done", nil
}

// AuditFlow and Activity

type AuditResult struct {
	Hostname string   `json:"hostname"`
	Platform string   `json:"platform"`
	CPUs     []string `json:"cpus"`
	MemoryMB uint64   `json:"memory_mb"`
	DiskGB   uint64   `json:"disk_gb"`
}

func AuditFlow(ctx workflow.Context) (AuditResult, error) {
	var result AuditResult
	ao := workflow.ActivityOptions{StartToCloseTimeout: 30 * time.Second}
	ctx = workflow.WithActivityOptions(ctx, ao)
	workflow.ExecuteActivity(ctx, AuditActivity).Get(ctx, &result)
	return result, nil
}

func AuditActivity(ctx context.Context) (AuditResult, error) {
	h, _ := host.Info()
	c, _ := cpu.Info()
	m, _ := mem.VirtualMemory()
	d, _ := disk.Usage("/")
	cpus := []string{}
	for _, x := range c {
		cpus = append(cpus, fmt.Sprintf("%s %d cores", x.ModelName, x.Cores))
	}
	return AuditResult{
		Hostname: h.Hostname,
		Platform: fmt.Sprintf("%s %s", h.Platform, h.PlatformVersion),
		CPUs:     cpus,
		MemoryMB: m.Total / 1024 / 1024,
		DiskGB:   d.Total / 1024 / 1024 / 1024,
	}, nil
}

func main() {
	regServer := flag.String("reg-server", "https://abc.feg.com.tw/oauth2/nats", "registration server base URL")
	httpAddr := flag.String("http-addr", ":8081", "local web UI listen address")
	flag.Parse()

	setStatus("idle")

	// auto registration with retry every 5s
	go func() {
		for {
			if err := performRegistration(*regServer); err != nil {
				fmt.Println("registration attempt failed:", err)
				time.Sleep(5 * time.Second)
				continue
			}
			fmt.Println("registration successful")
			break
		}
	}()

	h := webHandler(*regServer)
	server := &http.Server{Addr: *httpAddr, Handler: h}
	fmt.Println("web UI listening on", *httpAddr)
	server.ListenAndServe()
}

const indexHTML = `<!doctype html>
<html>
<head>
<meta charset="utf-8" />
<title>Worker Registration</title>
</head>
<body>
<h1>Device Worker</h1>
<p>Status: <span id="status">...</span></p>
<button id="register">Request Registration</button>
<pre id="log"></pre>
<script>
async function status() {
  const r = await fetch('/api/status');
  const j = await r.json();
  document.getElementById('status').innerText = j.status;
}
setInterval(status, 2000);
status();

document.getElementById('register').addEventListener('click', async ()=>{
  const r = await fetch('/api/register', {method:'POST'});
  const j = await r.json();
  document.getElementById('log').innerText = JSON.stringify(j, null, 2);
});
</script>
</body>
</html>`

