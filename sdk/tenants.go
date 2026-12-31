package sdk

import (
	"context"
	"encoding/json"
	"net/http"
	"regexp"
	"strings"
)

// TenantQuota uses absolute limits. Zero leaves a dimension unrestricted.
type TenantQuota struct {
	CPUMillis    int64 `json:"cpuMillis"`
	MemBytes     int64 `json:"memBytes"`
	StorageBytes int64 `json:"storageBytes"`
	Boxes        int64 `json:"boxes"`
	Instances    int64 `json:"instances"`
	Operations   int64 `json:"operations"`
}

type TenantStatus struct {
	Name  string      `json:"name"`
	Quota TenantQuota `json:"quota"`
	Used  TenantQuota `json:"used"`
}

var tenantPattern = regexp.MustCompile("^[a-z0-9]([a-z0-9-]{0,30}[a-z0-9])?$")

// ForTenant shares the transport and targets only tenant-scoped endpoints.
func (c *Client) ForTenant(name string) (*Client, error) {
	if c.tenant != "" || !tenantPattern.MatchString(name) || strings.Contains(name, "--") || name == "default" {
		return nil, ErrInvalid
	}
	scoped := *c
	scoped.tenant = name
	return &scoped, nil
}

// SetTenantQuota creates a tenant or replaces all of its quota dimensions.
func (c *Client) SetTenantQuota(ctx context.Context, q TenantQuota) (*TenantStatus, error) {
	if c.tenant == "" {
		return nil, ErrInvalid
	}
	body, err := json.Marshal(q)
	if err != nil {
		return nil, err
	}
	var st TenantStatus
	if err = c.do(ctx, http.MethodPut, "/api/"+APIVersion+"/quota", nil, body, &st); err != nil {
		return nil, err
	}
	return &st, nil
}

// TenantUsage returns the quota and the resources reserved against it.
func (c *Client) TenantUsage(ctx context.Context) (*TenantStatus, error) {
	if c.tenant == "" {
		return nil, ErrInvalid
	}
	var st TenantStatus
	if err := c.do(ctx, http.MethodGet, "/api/"+APIVersion+"/quota", nil, nil, &st); err != nil {
		return nil, err
	}
	return &st, nil
}
