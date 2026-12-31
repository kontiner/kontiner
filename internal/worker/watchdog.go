package worker

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

// Watchdog is the kernel's: it restarts the host when nobody writes to the
// device in time, also after this process is gone. Without a hardware watchdog
// it is the kernel's software one, which a kernel that hangs does not serve.
type Watchdog struct {
	Dir     string        // of the agent, to remember an armed device
	Timeout time.Duration // the longest that is accepted

	f *os.File
}

func (w *Watchdog) mark() string { return filepath.Join(w.Dir, "watchdog-armed") }

// Arm starts the watchdog. It takes the first device that is free and that can
// be stopped again.
func (w *Watchdog) Arm() error {
	if w.f != nil {
		return nil
	}
	err := w.arm()
	if errors.Is(err, fs.ErrNotExist) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if out, merr := exec.CommandContext(ctx, "modprobe", "softdog").CombinedOutput(); merr != nil {
			return fmt.Errorf("this host has no watchdog, and the software one does not load: %w: %s", merr, strings.TrimSpace(string(out)))
		}
		for range 20 { // udev makes the device
			if err = w.arm(); !errors.Is(err, fs.ErrNotExist) {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	return err
}

func (w *Watchdog) arm() error {
	devs, _ := filepath.Glob("/dev/watchdog[0-9]*")
	if len(devs) == 0 {
		return fmt.Errorf("watchdog: %w", fs.ErrNotExist)
	}
	var errs []error
	for _, dev := range devs {
		err := w.open(dev)
		if err == nil {
			return nil
		}
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (w *Watchdog) open(dev string) error {
	// Opening starts it. Where it cannot be stopped again, that would restart
	// the host after every stop of the agent.
	if b, err := os.ReadFile(filepath.Join("/sys/class/watchdog", filepath.Base(dev), "nowayout")); err != nil {
		return fmt.Errorf("%s: %w", dev, err)
	} else if strings.TrimSpace(string(b)) != "0" {
		return fmt.Errorf("%s cannot be stopped once it runs (nowayout)", dev)
	}
	if err := os.WriteFile(w.mark(), []byte(dev), 0o600); err != nil {
		return err
	}
	f, err := os.OpenFile(dev, os.O_WRONLY, 0)
	if err != nil {
		_ = os.Remove(w.mark())
		if errors.Is(err, unix.EBUSY) {
			return fmt.Errorf("%s is used by another program, such as systemd (RuntimeWatchdogSec)", dev)
		}
		return err
	}
	w.f = f
	want := int(w.Timeout / time.Second)
	serr := unix.IoctlSetPointerInt(int(f.Fd()), unix.WDIOC_SETTIMEOUT, want)
	got, err := unix.IoctlGetInt(int(f.Fd()), unix.WDIOC_GETTIMEOUT)
	if err != nil || got > want || got < 5 {
		w.Disarm()
		return fmt.Errorf("%s does not take a timeout of %ds: it has %d (%w)", dev, want, got, errors.Join(serr, err))
	}
	return nil
}

// Pet puts the restart off.
func (w *Watchdog) Pet() {
	if w.f != nil {
		_, _ = w.f.Write([]byte{'k'})
	}
}

// Disarm stops the watchdog.
func (w *Watchdog) Disarm() {
	if w.f == nil {
		return
	}
	_, _ = w.f.Write([]byte{'V'}) // the close is meant
	_ = w.f.Close()
	w.f = nil
	_ = os.Remove(w.mark())
}

// Release stops a watchdog that an agent which was killed left running. It is
// called once that agent's instances are gone.
func (w *Watchdog) Release() error {
	dev, err := os.ReadFile(w.mark())
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	f, err := os.OpenFile(string(dev), os.O_WRONLY, 0)
	if errors.Is(err, fs.ErrNotExist) { // the host was restarted since
		return os.Remove(w.mark())
	}
	if err != nil {
		return err
	}
	w.f = f
	w.Disarm()
	return nil
}
