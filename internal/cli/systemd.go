package cli

import (
	"errors"
	"fmt"
	"net"
	"os"
	"sync/atomic"

	"github.com/coreos/go-systemd/v22/daemon"
)

var errSystemdSocket = errors.New("--systemd requires NOTIFY_SOCKET; start this command from a systemd Type=notify service")

func requireSystemdSocket() error {
	if os.Getenv("NOTIFY_SOCKET") == "" {
		return errSystemdSocket
	}
	return nil
}

func notifySystemdReady() error {
	systemdSocket.Store(os.Getenv("NOTIFY_SOCKET"))
	sent, err := daemon.SdNotify(true, daemon.SdNotifyReady)
	if err != nil {
		return fmt.Errorf("notify systemd that startup is complete: %w", err)
	}
	if !sent {
		return errSystemdSocket
	}
	return nil
}

// systemdSocket is kept for later: SdNotify takes it out of the environment,
// which instances and tools would inherit.
var systemdSocket atomic.Value

// extendSystemdStop asks systemd to wait for at least 10 more seconds, past
// TimeoutStopSec, before it kills this process.
func extendSystemdStop() {
	path, _ := systemdSocket.Load().(string)
	if path == "" {
		return
	}
	c, err := net.DialUnix("unixgram", nil, &net.UnixAddr{Name: path, Net: "unixgram"})
	if err != nil {
		return // as without it: systemd kills this process in time
	}
	defer c.Close()
	_, _ = c.Write([]byte("EXTEND_TIMEOUT_USEC=10000000"))
}
