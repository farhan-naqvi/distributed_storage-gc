package store

import (
	"context"
	"database/sql"
	"errors"
	"metadata-service/internal/models"
	"time"
)

type Store struct {
	DB *sql.DB
}

func NewStore(db *sql.DB) *Store {
	return &Store{DB: db}
}

func (s *Store) CreateObject(ctx context.Context, name string) (string, error) {
	var id string

	query := `
		INSERT INTO objects (name, status)
		VALUES ($1, 'PENDING')
		RETURNING object_id
	`

	err := s.DB.QueryRowContext(ctx, query, name).Scan(&id)
	if err != nil {
		return "", err
	}

	return id, nil
}

func (s *Store) GetObject(ctx context.Context, id string) (*models.Object, error) {
	query := `
		SELECT object_id, name, size_bytes, deleted, created_at, deleted_at, status
		FROM objects
		WHERE object_id = $1
	`

	var obj models.Object
	var deletedAt *time.Time
	var size sql.NullInt64

	err := s.DB.QueryRowContext(ctx, query, id).Scan(
		&obj.ObjectID,
		&obj.Name,
		&size,
		&obj.Deleted,
		&obj.CreatedAt,
		&deletedAt,
		&obj.Status,
	)

	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
		return nil, err
	}

	if size.Valid {
		obj.SizeBytes = &size.Int64
	} else {
		obj.SizeBytes = nil
	}

	obj.DeletedAt = deletedAt
	return &obj, nil
}

func (s *Store) DeleteObject(ctx context.Context, objectID string) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}

	// safe rollback (no double-error noise)
	defer func() {
		_ = tx.Rollback()
	}()

	// 1. mark object deleted (idempotent)
	_, err = tx.ExecContext(ctx, `
		UPDATE objects
		SET deleted = true, deleted_at = NOW()
		WHERE object_id = $1 AND deleted = false
	`, objectID)
	if err != nil {
		return err
	}

	// 2. fetch chunk ids
	rows, err := tx.QueryContext(ctx, `
		SELECT chunk_id
		FROM object_chunks
		WHERE object_id = $1
	`, objectID)
	if err != nil {
		return err
	}
	defer rows.Close()

	chunkMap := make(map[string]struct{})

	for rows.Next() {
		var cid string
		if err := rows.Scan(&cid); err != nil {
			return err
		}
		chunkMap[cid] = struct{}{}
	}

	// 3. delete mappings FIRST (critical)
	_, err = tx.ExecContext(ctx, `
		DELETE FROM object_chunks
		WHERE object_id = $1
	`, objectID)
	if err != nil {
		return err
	}

	// 4. decrement ref count (GC will delete actual chunks)
	for cid := range chunkMap {
		_, err := tx.ExecContext(ctx, `
			UPDATE chunks
			SET ref_count = ref_count - 1
			WHERE chunk_id = $1
		`, cid)

		if err != nil {
			return err
		}
	}

	return tx.Commit()
}

func (s *Store) InsertChunk(ctx context.Context, hash, path string, size int64) (string, error) {
	var chunkID string

	err := s.DB.QueryRowContext(ctx, `
		INSERT INTO chunks (chunk_id, hash, size_bytes, storage_path, ref_count)
		VALUES (gen_random_uuid(), $1, $2, $3, 1)
		ON CONFLICT (hash)
		DO UPDATE SET ref_count = chunks.ref_count + 1
		RETURNING chunk_id
	`, hash, size, path).Scan(&chunkID)

	return chunkID, err
}

func (s *Store) InsertObjectChunk(ctx context.Context, objectID, chunkID string, order int) error {
	_, err := s.DB.ExecContext(ctx, `
		INSERT INTO object_chunks (object_id, chunk_id, order_index)
		VALUES ($1, $2, $3)
	`, objectID, chunkID, order)

	return err
}

/*package store

import (
	"context"
	"errors"
	"metadata-service/internal/models"
	"time"
	
	"database/sql"
	"github.com/jackc/pgx/v5"
)

type Store struct {
    DB *sql.DB
}

func NewStore(db *sql.DB) *Store {
    return &Store{DB: db}
}

func (s *Store) CreateObject(ctx context.Context, name string) (string, error) {
	var id string

	query := `
		INSERT INTO objects (name, status)
		VALUES ($1, 'PENDING')
		RETURNING object_id
	`

	err := s.DB.QueryRowContext(ctx, query, name).Scan(&id)
	if err != nil {
		return "", err
	}

	return id, nil
}

func (s *Store) GetObject(ctx context.Context, id string) (*models.Object, error) {
	query := `
		SELECT object_id, name, size_bytes, deleted, created_at, deleted_at, status
		FROM objects
		WHERE object_id = $1
	`

	var obj models.Object
	var deletedAt *time.Time
	var size sql.NullInt64

	err := s.DB.QueryRowContext(ctx, query, id).Scan(
		&obj.ObjectID,
		&obj.Name,
		&size,
		&obj.Deleted,
		&obj.CreatedAt,
		&deletedAt,
		&obj.Status,
	)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, err
		}
		return nil, err
	}

	if size.Valid {
		obj.SizeBytes = &size.Int64
	} else {
		obj.SizeBytes = nil
	}

	obj.DeletedAt = deletedAt
	return &obj, nil
}
*/
// func (s *Store) DeleteObject(ctx context.Context, id string) error {
//	query := `
//		UPDATE objects
//		SET deleted = true,
//		    deleted_at = NOW()
//		WHERE object_id = $1 AND deleted = false
//	`
//
//	cmdTag, err := s.DB.ExecContext(ctx, query, id)
//	if err != nil {
//		return err
//	}
//
//	// 🔥 CRITICAL: Idempotency guarantee
//	// If no rows updated → either:
//	// 1. Already deleted
//	// 2. Object does not exist
//	// In BOTH cases → return success (NO ERROR)
//
//	if cmdTag.RowsAffected() == 0 {
//		return nil
//	}
//
//	return nil
//}

/*func (s *Store) DeleteObject(ctx context.Context, id string) error {

	var deleted bool
	err := s.DB.QueryRowContext(ctx, `
        	SELECT deleted FROM objects WHERE object_id = $1
	`, id).Scan(&deleted)

	if err != nil {
        	return err
	}

	if deleted {
        	// Already deleted → skip GC
        	return nil
	}

        // 1. Mark object as deleted
        _, err := s.DB.ExecContext(ctx, `
                UPDATE objects
                SET deleted = true,
                    deleted_at = NOW()
                WHERE object_id = $1
        `, id)

        if err != nil {
                return err
        }

        // 2. Fetch all chunks
        chunkIDs, err := s.GetChunksByObjectID(ctx, id)
        if err != nil {
                return err
        }

	_, err = s.DB.ExecContext(ctx, `
        	DELETE FROM object_chunks
        	WHERE object_id = $1
	`, id)
	if err != nil {
        	return err
	}

	chunkMap := make(map[string]struct{})
	for _, cid := range chunkIDs {
        	chunkMap[cid] = struct{}{}
	}

	uniqueChunkIDs := make([]string, 0, len(chunkMap))
	for cid := range chunkMap {
        	uniqueChunkIDs = append(uniqueChunkIDs, cid)
	}

        // 3. 🔥 CRITICAL: delete mappings FIRST
        //_, err = s.DB.ExecContext(ctx, `
        //        DELETE FROM object_chunks
        //        WHERE object_id = $1
        //`, id)
        //if err != nil {
        //        return err
        //}

        // 4. GC: decrement ref counts and delete if needed
        for _, chunkID := range uniqueChunkIDs {

                refCount, err := s.DecrementRefCount(ctx, chunkID)
                if err != nil {
                        return err
                }

                if refCount == 0 {

                        path, err := s.GetChunkPath(ctx, chunkID)
                        if err != nil {
                                return err
                        }

                        if err := os.Remove(path); err != nil {
                                return err
                        }

                        if err := s.DeleteChunk(ctx, chunkID); err != nil {
                                return err
                        }
                }
        }

        return nil
}*/
/*
func (s *Store) DeleteObject(ctx context.Context, objectID string) error {
    tx, err := s.DB.BeginTx(ctx, nil)
    if err != nil {
        return err
    }
    defer tx.Rollback(ctx)

    // 1. Mark object deleted (idempotent)
    _, err = tx.ExecContext(ctx, `
        UPDATE objects
        SET deleted = true, deleted_at = NOW()
        WHERE object_id = $1 AND deleted = false
    `, objectID)
    if err != nil {
        return err
    }

    // 2. Get chunk IDs
    rows, err := tx.QueryContext(ctx, `
        SELECT chunk_id
        FROM object_chunks
        WHERE object_id = $1
    `, objectID)
    if err != nil {
        return err
    }
    defer rows.Close()

    chunkMap := make(map[string]struct{})

    for rows.Next() {
        var cid string
        if err := rows.Scan(&cid); err != nil {
            return err
        }
        chunkMap[cid] = struct{}{}
    }

    // 3. Delete mappings FIRST (CRITICAL)
    _, err = tx.ExecContext(ctx, `
        DELETE FROM object_chunks
        WHERE object_id = $1
    `, objectID)
    if err != nil {
        return err
    }

    // 4. Decrement ref_count safely
    for cid := range chunkMap {
        _, err := tx.ExecContext(ctx, `
            UPDATE chunks
            SET ref_count = GREATEST(ref_count - 1, 0)
            WHERE chunk_id = $1
        `, cid)
        if err != nil {
            return err
        }
    }

    return tx.Commit()
}

func (s *Store) InsertChunk(ctx context.Context, hash, path string, size int64) (string, error) {
    var chunkID string

    err := s.DB.QueryRowContext(ctx, `
    	INSERT INTO chunks (chunk_id, hash, size_bytes, storage_path, ref_count)
    	VALUES (gen_random_uuid(), $1, $2, $3, 1)
    	ON CONFLICT (hash)
    	DO UPDATE SET ref_count = chunks.ref_count + 1
    	RETURNING chunk_id
	`, hash, size, path).Scan(&chunkID)

    return chunkID, err
}

func (s *Store) InsertObjectChunk(ctx context.Context, objectID, chunkID string, order int) error {
	query := `
		INSERT INTO object_chunks (object_id, chunk_id, order_index)
		VALUES ($1, $2, $3)
	`

	_, err := s.DB.ExecContext(ctx, query, objectID, chunkID, order)
	return err
}

*/
