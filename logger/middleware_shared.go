package logger

import (
	"net"
)

// LogEntry is the standard structure for logging each request across all frameworks
type LogEntry struct {
	Time      string      `json:"time"`
	Method    string      `json:"method"`
	Path      string      `json:"path"`
	Status    int         `json:"status"`
	Latency   string      `json:"latency"`
	IP        string      `json:"ip"`
	ServerIP  string      `json:"server_ip,omitempty"`
	UserAgent string      `json:"user_agent"`
	Request   interface{} `json:"request,omitempty"`
	Response  interface{} `json:"response,omitempty"`
	Error     string      `json:"error,omitempty"`
	RequestID string      `json:"request_id,omitempty"`
}

// LocalServerIP caches the LAN IP so we don't query network interfaces on every request
var LocalServerIP = getServerIP()

// SafeStringBytes truncates byte slice if it's too long to prevent log bloat and memory leaks
func SafeStringBytes(b []byte, maxLen int) string {
	if len(b) == 0 {
		return ""
	}
	if len(b) > maxLen {
		return string(b[:maxLen]) + " ...[truncated]"
	}
	return string(b)
}

// getServerIP retrieves the LAN IP address of the current server. Link-local
// addresses (169.254.0.0/16) are self-assigned and not reachable from the LAN.
func getServerIP() string {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return "unknown"
	}
	for _, address := range addrs {
		if ipnet, ok := address.(*net.IPNet); ok && !ipnet.IP.IsLoopback() && !ipnet.IP.IsLinkLocalUnicast() {
			if ipnet.IP.To4() != nil {
				return ipnet.IP.String()
			}
		}
	}
	return "unknown"
}
