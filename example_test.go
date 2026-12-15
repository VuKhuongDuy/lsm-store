package lsmstore_test

import (
	"errors"
	"fmt"
	"log"
	"os"

	"lsmstore"
)

func Example() {
	dir, err := os.MkdirTemp("", "lsmstore-example")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)

	db, err := lsmstore.Open(dir, nil)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	for _, k := range []string{"apple", "banana", "cherry"} {
		if err := db.Put([]byte(k), []byte("fruit:"+k)); err != nil {
			log.Fatal(err)
		}
	}
	if err := db.Delete([]byte("banana")); err != nil {
		log.Fatal(err)
	}

	v, err := db.Get([]byte("apple"))
	fmt.Printf("apple = %s, %v\n", v, err)

	_, err = db.Get([]byte("banana"))
	fmt.Println("banana deleted:", errors.Is(err, lsmstore.ErrNotFound))

	// Scan the keys in [apple, d): a nil bound would leave that side open.
	it, err := db.NewIterator([]byte("apple"), []byte("d"))
	if err != nil {
		log.Fatal(err)
	}
	defer it.Close()
	for it.Next() {
		fmt.Printf("%s -> %s\n", it.Key(), it.Value())
	}
	if err := it.Err(); err != nil {
		log.Fatal(err)
	}

	// Output:
	// apple = fruit:apple, <nil>
	// banana deleted: true
	// apple -> fruit:apple
	// cherry -> fruit:cherry
}
