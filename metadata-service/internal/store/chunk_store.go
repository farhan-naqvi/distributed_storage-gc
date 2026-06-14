package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	
	"os"
	"path/filepath"
	"github.com/jackc/pgx/v5"
)

const ChunkSize = 4 * 1024 * 1024 // 4MB

func (s *Store) WriteChunk(ctx context.Context, data []byte) (string, string, int64, error) {
	hashBytes := sha256.Sum256(data)
	hash := hex.EncodeToString(hashBytes[:])

	dir := filepath.Join("data/chunks", hash[:2], hash[2:4])

	err := os.MkdirAll(dir, 0755)
	if err != nil {
		return "", "", 0, err
	}

	path := filepath.Join(dir, hash)

	// If file already exists → skip writing (dedup-ready)
	if _, err := os.Stat(path); os.IsNotExist(err) {
		err = os.WriteFile(path, data, 0644)
		if err != nil {
			return "", "", 0, err
		}
	}

	return hash, path, int64(len(data)), nil
}

func (s *Store) GetChunkByHash(ctx context.Context, hash string) (string, bool, error) {
	var chunkID string

	err := s.DB.QueryRowContext(ctx, `
		SELECT chunk_id FROM chunks WHERE hash = $1
	`, hash).Scan(&chunkID)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", false, nil
		}
		return "", false, err
	}

	return chunkID, true, nil
}

func (s *Store) CreateChunk(ctx context.Context, hash, path string, size int64) (string, error) {
	var chunkID string

	err := s.DB.QueryRowContext(ctx, `
		INSERT INTO chunks (hash, size_bytes, storage_path, ref_count)
		VALUES ($1, $2, $3, 1)
		RETURNING chunk_id
	`, hash, size, path).Scan(&chunkID)

	return chunkID, err
}

func (s *Store) GetChunksByObjectID(ctx context.Context, objectID string) ([]string, error) {
	query := `
		SELECT c.chunk_id
		FROM chunks c
		JOIN object_chunks oc ON c.chunk_id = oc.chunk_id
		WHERE oc.object_id = $1
		ORDER BY oc.order_index ASC
	`

	rows, err := s.DB.QueryContext(ctx, query, objectID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var chunkIDs []string

	for rows.Next() {
		var chunkID string
		if err := rows.Scan(&chunkID); err != nil {
			return nil, err
		}
		chunkIDs = append(chunkIDs, chunkID)
	}

	return chunkIDs, nil
}

func (s *Store) DecrementRefCount(ctx context.Context, chunkID string) (int64, error) {
	var refCount int64

	err := s.DB.QueryRowContext(ctx, `
		UPDATE chunks
		SET ref_count = ref_count - 1
		WHERE chunk_id = $1
		RETURNING ref_count
	`, chunkID).Scan(&refCount)

	return refCount, err
}

func (s *Store) DeleteChunk(ctx context.Context, chunkID string) error {
	_, err := s.DB.ExecContext(ctx, `
		DELETE FROM chunks WHERE chunk_id = $1
	`, chunkID)
	return err
}

func (s *Store) GetChunkPath(ctx context.Context, chunkID string) (string, error) {
	var path string

	err := s.DB.QueryRowContext(ctx, `
		SELECT storage_path FROM chunks WHERE chunk_id = $1
	`, chunkID).Scan(&path)

	return path, err
}

