package main

import (
	"context"
	"database/sql"
	"log"
	"net"
	"time"

	_ "github.com/lib/pq"
	"google.golang.org/grpc"

	"metadata-service/internal/api"
	"metadata-service/internal/gc"
	"metadata-service/internal/store"
	pb "metadata-service/proto"
)

func main() {
	// ✅ FIX: Initialize DB properly
	db, err := sql.Open("postgres", "postgres://admin:admin@localhost:5432/storage?sslmode=disable")
	if err != nil {
		log.Fatalf("DB connection failed: %v", err)
	}

	if err := db.Ping(); err != nil {
		log.Fatalf("DB ping failed: %v", err)
	}

	defer db.Close()

	// ✅ Pass DB into store
	st := store.NewStore(db)

	// ✅ KEEP your GC worker (this is GOOD design)
	gcWorker := gc.NewGCWorker(db)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go gcWorker.Start(ctx, 30*time.Second)

	// ✅ gRPC setup
	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}

	grpcServer := grpc.NewServer()

	pb.RegisterMetadataServiceServer(grpcServer, &api.Server{
		Store: st,
	})

	log.Println("🚀 gRPC server running on :50051")

	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}

/*package main

import (
        "log"
        "net"
        "time"
        "context"

        "google.golang.org/grpc"

        "metadata-service/internal/store"
        "metadata-service/internal/api"
        "metadata-service/internal/gc"
        pb "metadata-service/proto"
)

func main() {
        st, err := store.NewStore()
        if err != nil {
                log.Fatalf("DB connection failed: %v", err)
        }

        defer st.DB.Close()

        // Start GC worker (IMPORTANT: replaces RunGarbageCollector loop)
        gcWorker := gc.NewGCWorker(st.DB)
        ctx, cancel := context.WithCancel(context.Background())
        defer cancel()

        go gcWorker.Start(ctx, 30*time.Second)

        lis, err := net.Listen("tcp", ":50051")
        if err != nil {
                log.Fatalf("failed to listen: %v", err)
        }

        grpcServer := grpc.NewServer()

        pb.RegisterMetadataServiceServer(grpcServer, &api.Server{
                Store: st,
        })

        log.Println("🚀 gRPC server running on :50051")

        if err := grpcServer.Serve(lis); err != nil {
                log.Fatalf("failed to serve: %v", err)
        }
}*/
/*package main

import (
	"log"
	"net"
	"time"
	"context"
	"fmt"

	"google.golang.org/grpc"
	"metadata-service/internal/store"
	"metadata-service/internal/api"
	pb "metadata-service/proto"
)

func main() {
	store, err := store.NewStore()
	if err != nil {
		log.Fatalf("DB connection failed: %v", err)
	}
	defer store.DB.Close()

	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}

	grpcServer := grpc.NewServer()

	pb.RegisterMetadataServiceServer(grpcServer, &api.Server{
		Store: store,
	})

	log.Println("🚀 gRPC server running on :50051")
	
	go func() {
    	for {
        	err := store.RunGarbageCollector(context.Background())
        	if err != nil {
            		fmt.Println("GC error:", err)
        	}
        		time.Sleep(30 * time.Second)
    		}
	}()

	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}

}*/
