// Copyright 2020 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Copied from github.com/ethersphere/bee/v2 at bee commit b485410b20180e5bee522d1c3a5a7d460008fe40.

package file

// AbortError should be returned whenever a file operation is terminated
// before it has completed.
type AbortError struct {
	err error
}

// NewAbortError creates a new AbortError instance.
func NewAbortError(err error) error {
	return &AbortError{
		err: err,
	}
}

// Unwrap returns an underlying error.
func (e *AbortError) Unwrap() error {
	return e.err
}

// Error implements standard go error interface.
func (e *AbortError) Error() string {
	return e.err.Error()
}

// HashError should be returned whenever a file operation is terminated
// before it has completed.
type HashError struct {
	err error
}

// NewHashError creates a new HashError instance.
func NewHashError(err error) error {
	return &HashError{
		err: err,
	}
}

// Unwrap returns an underlying error.
func (e *HashError) Unwrap() error {
	return e.err
}

// Error implements standard go error interface.
func (e *HashError) Error() string {
	return e.err.Error()
}
