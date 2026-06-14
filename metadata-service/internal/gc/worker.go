package gc

import (
	"context"
	"database/sql"
	"log"
	"os"
	"time"
	"math/rand"
)

type GCWorker struct {
	db *sql.DB
}

func NewGCWorker(db *sql.DB) *GCWorker {
	return &GCWorker{db: db}
}

// Start runs the GC loop
func (w *GCWorker) Start(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	rand.Seed(time.Now().UnixNano())
	log.Println("GC Worker started...")

	for {
		select {
		case <-ctx.Done():
			log.Println("GC Worker stopping...")
			return

		case <-ticker.C:
			jitter := time.Duration(rand.Intn(500)) * time.Millisecond
			time.Sleep(jitter)
			if err := w.runOnce(ctx); err != nil {
				log.Println("GC run error:", err)
			}
		}
	}
}

func (w *GCWorker) runOnce(ctx context.Context) error {
	log.Println("GC Worker: scanning for orphan chunks...")

	// STEP 1: process deleted objects
	if err := w.processDeletedObjects(ctx); err != nil {
		log.Println("deleted object GC error:", err)
	}

	processed := 0
	maxPerRun := 1000
	for {
		tx, err := w.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}

		type chunk struct {
			id   string
			path string
		}

		var chunks []chunk

		rows, err := tx.QueryContext(ctx, `
			SELECT c.chunk_id, c.storage_path
			FROM chunks c
			WHERE NOT EXISTS (
				SELECT 1 FROM object_chunks oc
				WHERE oc.chunk_id = c.chunk_id
			)
			LIMIT 100
		`)
		if err != nil {
			tx.Rollback()
			return err
		}

		for rows.Next() {
			var c chunk
			if err := rows.Scan(&c.id, &c.path); err != nil {
				rows.Close()
				tx.Rollback()
				return err
			}
			chunks = append(chunks, c)
		}
		rows.Close()

		// 🔥 EXIT CONDITION
		if len(chunks) == 0 {
			tx.Rollback()
			log.Println("GC: no more orphan chunks")
			return nil
		}

		processed += len(chunks)

		if processed >= maxPerRun {
    			tx.Rollback()
    			log.Println("GC: reached max work limit")
    			return nil
		}

		log.Printf("GC: processing batch of %d chunks\n", len(chunks))

		for _, c := range chunks {
			if err := os.Remove(c.path); err != nil && !os.IsNotExist(err) {
				log.Println("file delete error:", err)
				continue
			}

			_, err := tx.ExecContext(ctx, `
				DELETE FROM chunks WHERE chunk_id = $1
			`, c.id)

			if err != nil {
				log.Println("db delete error:", err)
				continue
			}
		}

		if err := tx.Commit(); err != nil {
			return err
		}

		// 🔥 THROTTLE (important)
		time.Sleep(200 * time.Millisecond)
	}
}

func (w *GCWorker) processObject(ctx context.Context, tx *sql.Tx, objectID string) error {

	// Get chunk IDs for object
	rows, err := tx.QueryContext(ctx, `
		SELECT chunk_id
		FROM object_chunks
		WHERE object_id = $1
	`, objectID)
	if err != nil {
		return err
	}
	defer rows.Close()

	var chunkIDs []string
	for rows.Next() {
		var cid string
		if err := rows.Scan(&cid); err != nil {
			return err
		}
		chunkIDs = append(chunkIDs, cid)
	}

	// Process each chunk
	for _, chunkID := range chunkIDs {
		if err := w.handleChunk(ctx, tx, chunkID); err != nil {
			log.Println("chunk error:", chunkID, err)
		}
	}

	// Optional: cleanup mappings (idempotent safety)
	_, err = tx.ExecContext(ctx, `
		DELETE FROM object_chunks
		WHERE object_id = $1
	`, objectID)

	return err
}

func (w *GCWorker) handleChunk(ctx context.Context, tx *sql.Tx, chunkID string) error {

    // Decrement ref_count
    _, err := tx.ExecContext(ctx, `
        UPDATE chunks
        SET ref_count = GREATEST(ref_count - 1, 0)
        WHERE chunk_id = $1
    `, chunkID)
    if err != nil {
        return err
    }

    // Get updated ref_count + path
    var refCount int
    var path string

    err = tx.QueryRowContext(ctx, `
        SELECT ref_count, storage_path
        FROM chunks
        WHERE chunk_id = $1
    `, chunkID).Scan(&refCount, &path)

    if err != nil {
        return err
    }

    if refCount <= 0 {
        // Delete file
        if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
            return err
        }

        // Delete DB row
        _, err = tx.ExecContext(ctx, `
            DELETE FROM chunks
            WHERE chunk_id = $1
        `, chunkID)
        if err != nil {
            return err
        }
    }

    return nil
}

func (w *GCWorker) processDeletedObjects(ctx context.Context) error {
	tx, err := w.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx, `
		SELECT object_id
		FROM objects
		WHERE deleted = true
		LIMIT 50
	`)
	if err != nil {
		return err
	}
	defer rows.Close()

	var objectIDs []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		objectIDs = append(objectIDs, id)
	}

	if len(objectIDs) == 0 {
		return tx.Commit()
	}

	log.Printf("GC: processing %d deleted objects\n", len(objectIDs))

	for _, objectID := range objectIDs {
		if err := w.processObject(ctx, tx, objectID); err != nil {
			log.Println("object GC error:", objectID, err)
			continue
		}

		// ✅ mark as fully processed (important!)
		_, err := tx.ExecContext(ctx, `
			DELETE FROM objects
			WHERE object_id = $1
		`, objectID)

		if err != nil {
			log.Println("object delete error:", err)
			continue
		}
	}

	return tx.Commit()
}
