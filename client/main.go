package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"time"

	pb "client/proto"

	"google.golang.org/grpc"
)


const ChunkSize = 4 * 1024 * 1024 // must match server


func main() {
	if len(os.Args) < 2 {
		log.Fatalf("Usage:\n upload <file>\n download <object_id> <output_file>\n delete <object_id>")
	}

	command := os.Args[1]

	conn, err := grpc.Dial("localhost:50051", grpc.WithInsecure())
	if err != nil {
		log.Fatalf("Failed to connect: %v", err)
	}
	defer conn.Close()

	client := pb.NewMetadataServiceClient(conn)

	switch command {

	case "upload":
		if len(os.Args) < 3 {
			log.Fatalf("Usage: upload <file_path>")
		}
		upload(client, os.Args[2])

	case "download":
		if len(os.Args) < 4 {
			log.Fatalf("Usage: download <object_id> <output_file>")
		}
		download(client, os.Args[2], os.Args[3])

	case "delete":
		if len(os.Args) < 3 {
			log.Fatalf("Usage: delete <object_id>")
		}
		deleteObject(client, os.Args[2])

	default:
		log.Fatalf("Unknown command: %s", command)
	}
}

func upload(client pb.MetadataServiceClient, filePath string) {
	stream, err := client.UploadObject(context.Background())
	if err != nil {
		log.Fatalf("Error creating stream: %v", err)
	}

	file, err := os.Open(filePath)
	if err != nil {
		log.Fatalf("Failed to open file: %v", err)
	}
	defer file.Close()

	buffer := make([]byte, ChunkSize)

	firstChunk := true

	for {
		n, err := file.Read(buffer)
		if err == io.EOF {
			break
		}
		if err != nil {
			log.Fatalf("File read error: %v", err)
		}

		req := &pb.UploadObjectRequest{
			Chunk: buffer[:n],
		}

		if firstChunk {
			req.Name = filePath
			firstChunk = false
		}

		if err := stream.Send(req); err != nil {
			log.Fatalf("Stream send error: %v", err)
		}
	}

	resp, err := stream.CloseAndRecv()
	if err != nil {
		log.Fatalf("Error receiving response: %v", err)
	}

	fmt.Println("✅ Upload complete!")
	fmt.Println("Object ID:", resp.ObjectId)
}

func download(client pb.MetadataServiceClient, objectID, outputFile string) {
	stream, err := client.DownloadObject(context.Background(), &pb.GetObjectRequest{
		ObjectId: objectID,
	})
	if err != nil {
		log.Fatalf("Download error: %v", err)
	}

	file, err := os.Create(outputFile)
	if err != nil {
		log.Fatalf("Failed to create file: %v", err)
	}
	defer file.Close()

	for {
		resp, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			log.Fatalf("Stream receive error: %v", err)
		}

		_, err = file.Write(resp.Chunk)
		if err != nil {
			log.Fatalf("File write error: %v", err)
		}
	}

	fmt.Println("✅ Download complete:", outputFile)
}

func deleteObject(client pb.MetadataServiceClient, objectID string) {
	resp, err := client.DeleteObject(context.Background(), &pb.DeleteObjectRequest{
		ObjectId: objectID,
	})
	if err != nil {
		log.Fatalf("Delete error: %v", err)
	}

	fmt.Println("✅ Delete success:", resp.Success)
	time.Sleep(500 * time.Millisecond)
}
