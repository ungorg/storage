package main

import (
	"context"
	"fmt"
	"time"

	"codeberg.org/ungo/storage"
	"codeberg.org/ungo/storage/drivers/dlht"
	"codeberg.org/ungo/storage/drivers/fs"
	"codeberg.org/ungo/storage/drivers/memory"
)

type User struct {
	Name  string `json:"name"`
	Email string `json:"email"`
}

func main() {
	ctx := context.Background()

	// --- memory driver ---
	s := storage.New(memory.New())

	s.SetItem(ctx, "users/1", User{Name: "yehorovye", Email: "me@elisiei.xyz"})

	var u User
	s.GetItem(ctx, "users/1", &u)
	fmt.Println(u.Name)

	s.Mount("uploads", fs.New("./uploads"))

	s.SetRaw(ctx, "uploads/avatar.png", []byte{0x89, 0x50, 0x4E, 0x47})
	raw, _ := s.GetRaw(ctx, "uploads/avatar.png")
	fmt.Println(len(raw))

	exists, _ := s.Has(ctx, "users/1")
	keys, _ := s.Keys(ctx, "users")
	s.Del(ctx, "users/1")
	fmt.Println(exists, keys)

	// snapshot / hydrate
	snap, _ := s.Snapshot(ctx, "")
	fresh := storage.New(memory.New())
	fresh.Hydrate(ctx, snap)

	// --- dlht driver ---
	dlhtStore := storage.New(dlht.New(dlht.Options{InitialSize: 64}))
	dlhtStore.SetItem(ctx, "counter/visits", 42)

	var visits int
	dlhtStore.GetItem(ctx, "counter/visits", &visits)
	fmt.Println("visits:", visits)

	// --- watch ---
	watchStore := storage.New(memory.New())
	events, err := watchStore.Watch(ctx, "")
	if err != nil {
		panic(err)
	}

	go func() {
		for e := range events {
			fmt.Printf("watch event=%-8s key=%s\n", e.Event, e.Key)
		}
	}()

	watchStore.SetItem(ctx, "notes/1", "hello")
	watchStore.SetItem(ctx, "notes/2", "world")
	watchStore.Del(ctx, "notes/1")
	watchStore.Clear(ctx, "notes")

	// watcher channel is cleaned up when context is cancelled
	cctx, cancel := context.WithCancel(context.Background())
	cevents, _ := watchStore.Watch(cctx, "")
	cancel()
	time.Sleep(time.Millisecond)
	fmt.Println("watcher cleaned up:", len(cevents) == 0)
}
