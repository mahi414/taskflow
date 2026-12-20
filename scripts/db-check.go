
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"taskflow/internal/database"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := database.NewPool(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	var result int

	err = pool.QueryRow(ctx, "SELECT 1").Scan(&result)
	if err != nil {
		log.Fatal(err)
	}

	fmt.Println("Database connected successfully!")
	fmt.Println("Query result:", result)
}
