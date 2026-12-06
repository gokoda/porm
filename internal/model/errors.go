package model

import "github.com/gokoda/core/errs"

// NotFound is the error every backend returns for a missing row.
func NotFound(s *Schema, id any) error {
	return errs.NotFound("%s %v not found", s.Table, id)
}

// VersionConflict is the error every backend returns when an update's
// version check fails.
func VersionConflict(s *Schema, id any) error {
	return errs.Conflict("%s %v was changed by someone else; reload it and try again", s.Table, id).
		WithCode("version_conflict")
}

// Duplicate is the error for inserting a primary key that already exists.
func Duplicate(s *Schema, id any) error {
	return errs.Conflict("%s %v already exists", s.Table, id)
}
