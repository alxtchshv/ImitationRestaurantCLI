package restaurant

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

type Restaurant struct {
	name            string
	cooksCount      int
	waitersCount    int
	ordersChan      chan Order
	tasksChan       chan DishTask
	readyDishesChan chan ReadyDish
	notifications   chan string
	ctx             context.Context
	cancel          context.CancelFunc
	workersWG       sync.WaitGroup
	stats           *Stats
	ordersMap       map[int]*Order
	ordersMu        sync.RWMutex
	totalEarn       atomic.Int64
	menu            map[int]Dish
}

type ReadyDish struct {
	OrderID    int
	DishID     int
	DishName   string
	Chef       string
	PreparedAt time.Time
}

type Dish struct {
	ID         int
	Name       string
	Category   string
	PrepTime   time.Duration
	Complexity int
	Price      float64
}

type DishTask struct {
	OrderID  int
	Dish     Dish
	Customer string
}

type Order struct {
	ID        int
	Customer  string
	Items     []Dish
	Status    OrderStatus
	TotalCost float64
	CreatedAt time.Time
	ReadyAt   time.Time
}

type OrderStatus string

const (
	StatusNew     OrderStatus = "new"
	StatusCooking OrderStatus = "cooking"
	StatusReady   OrderStatus = "ready"
	StatusFailed  OrderStatus = "failed"
)

type StatsDish struct {
	name  string
	count int
}

type Stats struct {
	mu            sync.RWMutex
	TotalOrders   atomic.Int32
	Completed     atomic.Int32
	AvgPrepTime   time.Duration
	PopularDishes map[string]int
	Errors        []string
}

func NewStats() *Stats {
	return &Stats{
		mu:            sync.RWMutex{},
		TotalOrders:   atomic.Int32{},
		Completed:     atomic.Int32{},
		AvgPrepTime:   0,
		PopularDishes: make(map[string]int, 15),
		Errors:        make([]string, 0, 5),
	}
}

func NewRestaurant(name string,
	cooksCount int,
	waitersCount int,
	ctx context.Context,
	cancel context.CancelFunc,
) *Restaurant {

	return &Restaurant{
		name:            name,
		cooksCount:      cooksCount,
		waitersCount:    waitersCount,
		ordersChan:      make(chan Order),
		tasksChan:       make(chan DishTask),
		readyDishesChan: make(chan ReadyDish),
		notifications:   make(chan string),
		ctx:             ctx,
		cancel:          cancel,
		ordersMap:       make(map[int]*Order),
		ordersMu:        sync.RWMutex{},
		workersWG:       sync.WaitGroup{},
		stats:           NewStats(),
		menu:            MenuByID,
	}

}
