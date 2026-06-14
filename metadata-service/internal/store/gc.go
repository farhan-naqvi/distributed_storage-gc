package store

import (
	"context"
	"os"
)

func (s *Store) RunGarbageCollector(ctx context.Context) error {

	rows, err := s.DB.QueryContext(ctx, `
		SELECT chunk_id, storage_path
		FROM chunks
		WHERE ref_count <= 0
	`)
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var chunkID string
		var path string

		if err := rows.Scan(&chunkID, &path); err != nil {
			return err
		}

		// Delete file
		if err := os.Remove(path); err != nil {
			continue // don't crash GC
		}

		// Delete DB record
		_, err = s.DB.ExecContext(ctx, `
			DELETE FROM chunks WHERE chunk_id = $1
		`, chunkID)

		if err != nil {
			continue
		}
	}

	return nil
}
