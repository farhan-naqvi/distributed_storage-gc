package api

import (
	"context"
	"errors"
	"metadata-service/internal/store"
	pb "metadata-service/proto"
	"io"
	"os"
	"fmt"

	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Server struct {
	pb.UnimplementedMetadataServiceServer
	Store *store.Store
}

func (s *Server) CreateObject(ctx context.Context, req *pb.CreateObjectRequest) (*pb.CreateObjectResponse, error) {
	id, err := s.Store.CreateObject(ctx, req.Name)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	return &pb.CreateObjectResponse{
		ObjectId: id,
	}, nil
}

func (s *Server) GetObject(ctx context.Context, req *pb.GetObjectRequest) (*pb.GetObjectResponse, error) {
	obj, err := s.Store.GetObject(ctx, req.ObjectId)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, status.Error(codes.NotFound, "object not found")
		}
		return nil, status.Error(codes.Internal, err.Error())
	}

	// 🔥 IMPORTANT DESIGN CHOICE
	// Treat deleted objects as NOT FOUND (recommended)
	if obj.Deleted {
		return nil, status.Error(codes.NotFound, "object deleted")
	}

	var size int64
	if obj.SizeBytes != nil {
    	size = *obj.SizeBytes
	}
	return &pb.GetObjectResponse{
		ObjectId:  obj.ObjectID,
		Name:      obj.Name,
		SizeBytes: size,
		Deleted:   obj.Deleted,
	}, nil
}

func (s *Server) DeleteObject(ctx context.Context, req *pb.DeleteObjectRequest) (*pb.DeleteObjectResponse, error) {
	err := s.Store.DeleteObject(ctx, req.ObjectId)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	// Always success (idempotent)
	return &pb.DeleteObjectResponse{
		Success: true,
	}, nil
}

func (s *Server) UploadObject(stream pb.MetadataService_UploadObjectServer) error {
    ctx := stream.Context()

    // 🔥 START TRANSACTION
    tx, err := s.Store.DB.BeginTx(ctx, nil)
    if err != nil {
        return err
    }

    // Ensure rollback on failure
    // defer tx.Rollback(ctx)
    defer func() { _ = tx.Rollback() }()

    var objectID string
    order := 0

    for {
        req, err := stream.Recv()

        if err == io.EOF {

	 	if objectID == "" {
        		return status.Error(codes.InvalidArgument, "empty upload: no data received")
    		}

            // ✅ Mark object as READY
            _, err := tx.ExecContext(ctx, `
                UPDATE objects
                SET status = 'READY'
                WHERE object_id = $1
            `, objectID)

            if err != nil {
                return err
            }

            // ✅ COMMIT TRANSACTION
            if err := tx.Commit(); err != nil {
                return err
            }

            return stream.SendAndClose(&pb.UploadObjectResponse{
                ObjectId: objectID,
            })
        }

        if err != nil {
            return err
        }

        // First chunk → create object
        if objectID == "" {
            err := tx.QueryRowContext(ctx, `
                INSERT INTO objects (name, status)
                VALUES ($1, 'PENDING')
                RETURNING object_id
            `, req.Name).Scan(&objectID)

            if err != nil {
                return err
            }
        }

        // Write chunk to disk (OUTSIDE DB)
        hash, path, size, err := s.Store.WriteChunk(ctx, req.Chunk)
        if err != nil {
            return err
        }

        // Insert chunk (atomic dedup)
        var chunkID string
        err = tx.QueryRowContext(ctx, `
            INSERT INTO chunks (hash, size_bytes, storage_path, ref_count)
            VALUES ($1, $2, $3, 1)
            ON CONFLICT (hash)
            DO UPDATE SET ref_count = chunks.ref_count + 1
            RETURNING chunk_id
        `, hash, size, path).Scan(&chunkID)

        if err != nil {
            return err
        }

        // Insert mapping
        _, err = tx.ExecContext(ctx, `
            INSERT INTO object_chunks (object_id, chunk_id, order_index)
            VALUES ($1, $2, $3)
        `, objectID, chunkID, order)

        if err != nil {
            return err
        }

        order++
    }
}

func (s *Server) DownloadObject(req *pb.GetObjectRequest, stream pb.MetadataService_DownloadObjectServer) error {
	objectID := req.ObjectId

	// 1. Get object (optional validation)
	obj, err := s.Store.GetObject(context.Background(), objectID)
	if err != nil {
		return err
	}

	if obj.Deleted {
		return fmt.Errorf("object is deleted")
	}

	if obj.Status != "READY" {
    		return fmt.Errorf("object is not ready for download")
	}

	// 2. Get chunks in order
	rows, err := s.Store.DB.QueryContext(context.Background(), `
		SELECT c.storage_path
		FROM chunks c
		JOIN object_chunks oc ON c.chunk_id = oc.chunk_id
		WHERE oc.object_id = $1
		ORDER BY oc.order_index ASC
	`, objectID)
	if err != nil {
		return err
	}
	defer rows.Close()

	// 3. Stream chunks
	for rows.Next() {
		var path string
		if err := rows.Scan(&path); err != nil {
			return err
		}

		file, err := os.Open(path)
		if err != nil {
			return err
		}

		buffer := make([]byte, 4*1024*1024)

		for {
			n, err := file.Read(buffer)
			if err == io.EOF {
				break
			}
			if err != nil {
				file.Close()
				return err
			}

			err = stream.Send(&pb.DownloadObjectResponse{
				Chunk: buffer[:n],
			})
			if err != nil {
				file.Close()
				return err
			}
		}

		file.Close()
	}

	return nil

}
