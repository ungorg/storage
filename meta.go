package storage

import "time"

type Meta struct {
	CreatedAt  time.Time         `json:"createdat"`
	ModifiedAt time.Time         `json:"modifiedat"`
	Size       int64             `json:"size,omitempty"`
	Custom     map[string]string `json:"custom,omitempty"`
}
