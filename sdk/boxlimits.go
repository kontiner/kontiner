package sdk

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"time"
)

// BoxLimitsChange leaves nil fields untouched. An empty string removes a limit.
type BoxLimitsChange struct {
	CPU     *string `json:"cpu,omitempty"`
	Memory  *string `json:"memory,omitempty"`
	Storage *string `json:"storage,omitempty"`
}

// BoxLimitsStatus includes the maximum demand of the desired revision.
type BoxLimitsStatus struct {
	CPU       string    `json:"cpu"`
	Memory    string    `json:"memory"`
	Storage   string    `json:"storage"`
	UpdatedBy string    `json:"updatedBy"`
	UpdatedAt time.Time `json:"updatedAt"`
	Needed    struct {
		CPUMillis    int64 `json:"cpuMillis"`
		MemBytes     int64 `json:"memBytes"`
		StorageBytes int64 `json:"storageBytes"`
	} `json:"needed"`
	Volumes           map[string]int64 `json:"volumes"`
	Unenforced        []string         `json:"unenforced"`
	UnenforcedStorage []string         `json:"unenforcedStorage"`
}

// GetBoxLimits reads limits even before the first apply.
func (c *Client) GetBoxLimits(ctx context.Context, box string) (*BoxLimitsStatus, error) {
	return c.boxLimits(ctx, box, http.MethodGet, nil)
}

// SetBoxLimits updates only the supplied fields. Requires an operator.
func (c *Client) SetBoxLimits(ctx context.Context, box string, ch BoxLimitsChange) (*BoxLimitsStatus, error) {
	body, err := json.Marshal(ch)
	if err != nil {
		return nil, err
	}
	return c.boxLimits(ctx, box, http.MethodPatch, body)
}

func (c *Client) boxLimits(ctx context.Context, box, method string, body []byte) (*BoxLimitsStatus, error) {
	var out BoxLimitsStatus
	if err := c.do(ctx, method, "/api/"+APIVersion+"/boxes/"+url.PathEscape(box)+"/limits", nil, body, &out); err != nil {
		return nil, err
	}
	return &out, nil
}
