// Copyright 2020 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Copied from github.com/ethersphere/bee/v2 at bee commit b485410b20180e5bee522d1c3a5a7d460008fe40.

package simple

// WalkEntryFunc is the type of the function called for each entry visited
// by WalkEntry.
type WalkEntryFunc func(path string, entry Entry, err error) error

func (m *manifest) WalkEntry(root string, walkFn WalkEntryFunc) (err error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for k, v := range m.Entries {
		entry := newEntry(v.Ref, v.Meta)
		err = walkFn(k, entry, nil)
		if err != nil {
			return err
		}
	}

	return nil
}
