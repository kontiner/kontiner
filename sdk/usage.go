package sdk

import "time"

// InstanceUsage is what an instance used at its worker's last report.
type InstanceUsage struct {
	// CPUCores and MemoryBytes are nil when they are not known: not measured
	// yet, not running, or last reported too long ago. An instance that uses
	// nothing has 0.
	CPUCores    *float64 `json:"cpuCores,omitempty"`
	MemoryBytes *uint64  `json:"memoryBytes,omitempty"`
	// ReceivedBytes and SentBytes are what went over its network since it
	// started, also inside the cluster. Take the difference of two reports for
	// a rate. StorageBytes is about what it added to the files of its image,
	// outside volumes: what counts towards its storage limit, and nil without
	// one. All are nil when they are not known, and from an older worker.
	ReceivedBytes *uint64 `json:"receivedBytes,omitempty"`
	SentBytes     *uint64 `json:"sentBytes,omitempty"`
	StorageBytes  *uint64 `json:"storageBytes,omitempty"`
	// ReportedAt is when the master got the report, by its clock.
	ReportedAt time.Time `json:"reportedAt"`
}
