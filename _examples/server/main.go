package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"

	"codeberg.org/ungo/storage"
	"codeberg.org/ungo/storage/drivers/dlht"
	httpdriver "codeberg.org/ungo/storage/drivers/http"
	"codeberg.org/ungo/storage/drivers/memory"
	"codeberg.org/ungo/storage/server"
)

type User struct {
	Name  string `json:"name"`
	Email string `json:"email"`
}

func main() {
	s := storage.New(memory.New())
	s.Mount("cache", dlht.New(dlht.Options{InitialSize: 1024}))

	srv := server.New(s, server.Options{
		Authorize: func(r *http.Request, req server.AuthRequest) error {
			if r.Header.Get("X-Api-Key") != "secret" {
				return errors.New("unauthorized")
			}
			return nil
		},
	})

	go func() {
		log.Println("server listening on :8080")
		log.Fatal(http.ListenAndServe(":8080", srv.Handler()))
	}()

	client := storage.New(httpdriver.New(httpdriver.Options{
		Base:    "http://localhost:8080",
		Headers: map[string]string{"X-Api-Key": "secret"},
	}))

	ctx := context.Background()

	client.SetItem(ctx, "users/1", User{Name: "Alice", Email: "alice@example.com"})
	client.SetItem(ctx, "users/2", User{Name: "Bob", Email: "bob@example.com"})
	client.SetItem(ctx, "cache/sessions/token-abc", "session-data")

	var u User
	client.GetItem(ctx, "users/1", &u)
	fmt.Println("users/1:", u)

	exists, _ := client.Has(ctx, "users/1")
	fmt.Println("users/1 exists:", exists)

	keys, _ := client.Keys(ctx, "users")
	fmt.Println("keys:", keys)

	events, err := client.Watch(ctx, "")
	if err != nil {
		log.Fatal(err)
	}

	go func() {
		for e := range events {
			fmt.Printf("watch event=%-8s key=%s\n", e.Event, e.Key)
		}
	}()

	client.SetItem(ctx, "users/3", User{Name: "elisiei"})
	client.Del(ctx, "users/3")

	select {}
}
