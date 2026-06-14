package models

import "time"

type Object struct {
	ObjectID  string
	Name      string
	SizeBytes *int64
	Deleted   bool
	CreatedAt time.Time
	DeletedAt *time.Time
	Status string
}
