package main

import (
	"log"
	"time"

	basicpb "basic/generated"

	pmx "github.com/protomux/protomux"
	"google.golang.org/protobuf/proto"
)

func main() {
	app := pmx.New(&pmx.Config{Debug: true})
	// Example (optional) auth: app.UseUpgrade(pmx.JWTAuth([]byte("devsecret")))

	// Register protobuf handlers using generated message types.
	app.RegisterProto(&basicpb.GetItemRequest{}, &basicpb.GetItemResponse{}, func(ctx *pmx.Ctx, req proto.Message) (proto.Message, error) {
		r := req.(*basicpb.GetItemRequest)
		return &basicpb.GetItemResponse{Id: r.GetId(), Name: "example", UpdatedUnix: time.Now().Unix()}, nil
	})
	app.RegisterProto(&basicpb.UpdateItemRequest{}, &basicpb.UpdateItemResponse{}, func(ctx *pmx.Ctx, req proto.Message) (proto.Message, error) {
		r := req.(*basicpb.UpdateItemRequest)
		return &basicpb.UpdateItemResponse{Id: r.GetId(), Name: r.GetName(), UpdatedUnix: time.Now().Unix()}, nil
	})

	log.Println("listening on :8080")
	if err := app.Run(":8080"); err != nil {
		log.Fatal(err)
	}
}
