package main

import (
	"context"
	"fmt"

	"codeberg.org/ungo/storage"
	"codeberg.org/ungo/storage/drivers/fs"
	"codeberg.org/ungo/storage/drivers/memory"
)

type User struct {
	Name  string `json:"name"`
	Email string `json:"email"`
}

func main() {
	ctx := context.Background()
	s := storage.New(memory.New())

	s.SetItem(ctx, "users/1", User{Name: "yehorovye", Email: "me@elisiei.xyz"})

	var u User
	s.GetItem(ctx, "users/1", &u)
	fmt.Println(u.Name) // yehorovye

	s.Mount("uploads", fs.New("./uploads"))

	s.SetRaw(ctx, "uploads/avatar.png", []byte{0x89, 0x50, 0x4E, 0x47})
	raw, _ := s.GetRaw(ctx, "uploads/avatar.png")
	fmt.Println(len(raw)) // 4

	exists, _ := s.Has(ctx, "users/1") // true
	keys, _ := s.Keys(ctx, "users")    // ["users/1"]
	s.Del(ctx, "users/1")
	fmt.Println(exists, keys)

	// snapshot
	snap, _ := s.Snapshot(ctx, "")
	fresh := storage.New(memory.New())
	fresh.Hydrate(ctx, snap)

}
