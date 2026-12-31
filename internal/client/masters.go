package client

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
)

// kt keeps the addresses of the other masters that it learned beside its
// config, by the server that the user gave. The config stays as they wrote it.
// It is a cache: kt works without it as long as that server answers.

func mastersPath(config string) string { return filepath.Join(filepath.Dir(config), "masters.json") }

func readMasters(config string) map[string][]string {
	all := map[string][]string{}
	if raw, err := os.ReadFile(mastersPath(config)); err == nil && json.Unmarshal(raw, &all) != nil {
		return map[string][]string{}
	}
	return all
}

func knownMasters(config, server string) []string { return readMasters(config)[server] }

func rememberMasters(config, server string, others []string) {
	all := readMasters(config)
	if slices.Equal(all[server], others) {
		return
	}
	if len(others) == 0 {
		delete(all, server)
	} else {
		all[server] = others
	}
	raw, err := json.MarshalIndent(all, "", "  ")
	if err != nil || os.MkdirAll(filepath.Dir(config), 0o700) != nil {
		return
	}
	f, err := os.CreateTemp(filepath.Dir(config), ".masters-*")
	if err != nil {
		return
	}
	_, err = f.Write(append(raw, '\n'))
	if cerr := f.Close(); err != nil || cerr != nil || os.Rename(f.Name(), mastersPath(config)) != nil {
		os.Remove(f.Name())
	}
}
