package main

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"restaurant/restaurant"
	"strconv"
	"time"
)

func main() {
	restaurantCtx, cancelRestaurant := context.WithCancel(context.Background())
	go func() {
		time.Sleep(30 * time.Second)
		defer cancelRestaurant()
	}()

	scanner := bufio.NewScanner(os.Stdin)
	fmt.Printf("Введите название рестика: ")
	scanner.Scan()
	restName := scanner.Text()

	fmt.Printf("Введите количсетво поваров: ")
	scanner.Scan()
	cooksCount, _ := strconv.Atoi(scanner.Text())

	fmt.Printf("Введите количество официантов: ")
	scanner.Scan()
	waitersCount, _ := strconv.Atoi(scanner.Text())

	myRest := restaurant.NewRestaurant(restName, cooksCount, waitersCount, restaurantCtx, cancelRestaurant)

	go myRest.Start()

	<-restaurantCtx.Done()

	fmt.Println("👋 Ресторан закрыт, программа завершена")
	time.Sleep(4 * time.Second)

	myRest.StatsReporter()
}
