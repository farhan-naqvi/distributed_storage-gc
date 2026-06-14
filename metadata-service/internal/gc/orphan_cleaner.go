package gc

import (
	"context"
	"log"
	"os"
	"path/filepath"
)

func (w *GCWorker) cleanOrphanFiles(ctx context.Context) error {
    root := filepath.Join("data", "chunks")

    log.Println("GC: scanning for orphan files...")

    err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
        if err != nil {
            return err
        }

        if info.IsDir() {
            return nil
        }

        // 🔒 Safety: ensure we never delete outside chunk dir
        if !filepath.HasPrefix(path, root) {
            log.Println("Skipping suspicious path:", path)
            return nil
        }

        cleanPath := filepath.Clean(path)

        var exists bool
        err = w.db.QueryRowContext(ctx, `
            SELECT EXISTS (
                SELECT 1 FROM chunks WHERE storage_path = $1
            )
        `, cleanPath).Scan(&exists)

        if err != nil {
            return err
        }

        if !exists {
            log.Println("Deleting orphan file:", cleanPath)

            if err := os.Remove(cleanPath); err != nil && !os.IsNotExist(err) {
                return err
            }
        }

        return nil
    })

    return err
}
