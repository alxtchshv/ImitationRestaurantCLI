package restaurant

import (
	"bufio"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"time"
)

func (r *Restaurant) Start() {
	for i := 0; i < r.waitersCount; i++ {
		go r.generateOrders(i + 1)
	}

	for i := 0; i < r.cooksCount; i++ {
		r.workersWG.Add(1)
		go r.cookWorker(i)
	}

	r.workersWG.Add(1)
	go r.orderAssembler()

	go r.GracefulShutdown()

	for {
		select {
		case <-r.ctx.Done():
			fmt.Printf("🛑 Контекст завершился в Start()\n")
			return

		case order, ok := <-r.ordersChan:
			if !ok {
				fmt.Printf("🛑 Канал ordersChan закрыт в Start()\n")
				return
			}

			fmt.Printf("📋 Разбираем заказ #%d на отдельные блюда\n", order.ID)

			for _, orderDish := range order.Items {
				select {
				case <-r.ctx.Done():
					fmt.Printf("🛑 Прекращаю обработку заказа #%d - контекст завершен\n", order.ID)
					return
				case r.tasksChan <- DishTask{
					OrderID:  order.ID,
					Dish:     orderDish,
					Customer: order.Customer,
				}:
					fmt.Printf("   ➡️  Блюдо '%s' из заказа #%d отправлено поварам\n", orderDish.Name, order.ID)
				}
			}

			r.ordersMu.Lock()
			if order, exists := r.ordersMap[order.ID]; exists {
				if order.Status == StatusNew {
					order.Status = StatusCooking
					fmt.Printf("👨‍🍳 Заказ #%d начали готовить (%d блюд)\n", order.ID, len(order.Items))
				}
			}
			r.ordersMu.Unlock()
		}
	}
}

func (r *Restaurant) generateOrders(number int) {
	for {
		select {
		case <-r.ctx.Done():
			fmt.Printf("🛑 Официант %d: контекст завершился, прекращаю принимать заказы\n", number)
			return
		default:
			time.Sleep(time.Duration(rand.Intn(3)+2) * time.Second)

			select {
			case <-r.ctx.Done():
				fmt.Printf("🛑 Официант %d: контекст завершился перед созданием заказа\n", number)
				return
			default:
			}

			newOrder := r.generateRandomOrder(number)

			select {
			case <-r.ctx.Done():
				fmt.Printf("🛑 Официант %d: контекст завершился, не отправляю заказ #%d\n", number, newOrder.ID)
				return
			case r.ordersChan <- newOrder:
				r.ordersMu.Lock()
				r.ordersMap[newOrder.ID] = &newOrder
				r.ordersMu.Unlock()

				fmt.Printf("📝 Официант %d принял заказ #%d: %s, %d блюд, %.0f₽\n",
					number,
					newOrder.ID,
					newOrder.Customer,
					len(newOrder.Items),
					newOrder.TotalCost,
				)

				for i, dish := range newOrder.Items {
					fmt.Printf("   %d. %s (%.0f₽, готовится %v)\n",
						i+1, dish.Name, dish.Price, dish.PrepTime)

					r.stats.mu.Lock()
					r.stats.PopularDishes[dish.Name]++
					r.stats.mu.Unlock()
				}
			}
		}
	}
}

func (r *Restaurant) cookWorker(id int) {
	defer r.workersWG.Done()
	fmt.Printf("👨‍🍳 Повар %d: начал работу\n", id)

	var myTasks *DishTask

	for {
		if myTasks == nil {
			newTask, ok := <-r.tasksChan

			if !ok {
				fmt.Printf("👨‍🍳 Повар %d: канал задач закрыт, заканчиваю работу\n", id)
				return
			}

			myTasks = &newTask
			fmt.Printf("👨‍🍳 Повар %d: взял задачу - '%s' для заказа #%d (готовить %v)\n",
				id, myTasks.Dish.Name, myTasks.OrderID, myTasks.Dish.PrepTime)

		} else {
			fmt.Printf("⏳ Повар %d: готовит '%s' для заказа #%d...\n",
				id, myTasks.Dish.Name, myTasks.OrderID)

			time.Sleep(myTasks.Dish.PrepTime)

			fmt.Printf("✅ Повар %d: приготовил '%s' для заказа #%d\n",
				id, myTasks.Dish.Name, myTasks.OrderID)

			r.readyDishesChan <- ReadyDish{
				OrderID:    myTasks.OrderID,
				DishID:     myTasks.Dish.ID,
				DishName:   myTasks.Dish.Name,
				Chef:       "Chef " + strconv.Itoa(id),
				PreparedAt: time.Now(),
			}

			r.stats.mu.Lock()
			r.stats.Completed.Add(1)
			r.stats.PopularDishes[myTasks.Dish.Name]++
			r.stats.mu.Unlock()

			myTasks = nil

		}
	}
}

func (r *Restaurant) orderAssembler() {
	defer r.workersWG.Done()
	fmt.Printf("📦 Сборщик заказов: начал работу\n")

	waitMap := make(map[int][]ReadyDish)

	for {
		ready, ok := <-r.readyDishesChan
		if !ok {
			fmt.Printf("📦 Сборщик: канал готовых блюд закрыт, завершаю оставшиеся заказы\n")
			r.finalizeRemainingOrders(waitMap)
			fmt.Println("✅ Сборщик: все заказы учтены, потерь нет")
			return
		}

		waitMap[ready.OrderID] = append(waitMap[ready.OrderID], ready)

		fmt.Printf("📦 Сборщик: получил готовое блюдо '%s' для заказа #%d от %s\n",
			ready.DishName, ready.OrderID, ready.Chef)

		r.ordersMu.RLock()
		order, exists := r.ordersMap[ready.OrderID]
		r.ordersMu.RUnlock()

		if exists {
			readyCount := len(waitMap[ready.OrderID])
			totalCount := len(order.Items)

			fmt.Printf("📦 Заказ #%d: готово %d/%d блюд\n", ready.OrderID, readyCount, totalCount)

			if readyCount == totalCount {
				r.ordersMu.Lock()
				order.Status = StatusReady
				order.ReadyAt = time.Now()
				r.stats.TotalOrders.Add(1)
				r.totalEarn.Add(int64(order.TotalCost * 100))
				r.ordersMu.Unlock()

				fmt.Printf("🎉 Заказ #%d полностью готов и отдан клиенту %s!\n",
					ready.OrderID, order.Customer)
				fmt.Printf("   Блюда в заказе:\n")
				for i, dish := range waitMap[ready.OrderID] {
					fmt.Printf("   %d. %s (приготовил %s)\n", i+1, dish.DishName, dish.Chef)
				}

				delete(waitMap, ready.OrderID)
			}
		}
	}
}

func (r *Restaurant) finalizeRemainingOrders(waitMap map[int][]ReadyDish) {
	fmt.Printf("📦 Сборщик: обрабатываю %d незавершенных заказов\n", len(waitMap))

	for orderID, dishes := range waitMap {
		r.ordersMu.RLock()
		order, exists := r.ordersMap[orderID]
		r.ordersMu.RUnlock()

		if !exists {
			fmt.Printf("⚠️  Заказ #%d не найден в карте заказов\n", orderID)
			continue
		}

		if len(dishes) == len(order.Items) {
			r.ordersMu.Lock()
			order.Status = StatusReady
			r.stats.TotalOrders.Add(1)
			r.totalEarn.Add(int64(order.TotalCost * 100))
			r.ordersMu.Unlock()

			fmt.Printf("✅ Заказ #%d готов при закрытии (%d блюд)\n", orderID, len(dishes))
			for i, dish := range dishes {
				fmt.Printf("   %d. %s (приготовил %s)\n", i+1, dish.DishName, dish.Chef)
			}
		} else {
			r.ordersMu.Lock()
			order.Status = StatusFailed
			r.ordersMu.Unlock()

			fmt.Printf("⚠️  Заказ #%d не завершен (готово %d/%d блюд):\n",
				orderID, len(dishes), len(order.Items))
			fmt.Printf("   Готовые блюда:\n")
			for i, dish := range dishes {
				fmt.Printf("   ✅ %d. %s (приготовил %s)\n", i+1, dish.DishName, dish.Chef)
			}

		}
	}
}

func (r *Restaurant) StatsReporter() {

	fmt.Printf("Статистика ресторана %s за день:\n", r.name)
	fmt.Printf("Количество заказов:%d\n", r.stats.TotalOrders.Load())
	fmt.Printf("Количество приготовленных блюд:%d\n", r.stats.Completed.Load())
	r.TopNDishes()
	r.AvgTimePrep()
	totalEarnKopecks := r.totalEarn.Load()
	totalEarnRubles := float64(totalEarnKopecks) / 100.0
	fmt.Printf("Количество денег заработано: %.2f₽\n", totalEarnRubles)
}

func (r *Restaurant) GracefulShutdown() {
	go func() {
		fmt.Printf("⏸️  GracefulShutdown: ожидаю сигнала завершения...\n")
		<-r.ctx.Done()

		fmt.Printf("🛑 GracefulShutdown: получен сигнал завершения\n")
		fmt.Printf("🛑 Шаг 1: закрываю ordersChan (больше не принимаем новые заказы)\n")
		close(r.ordersChan)

		fmt.Printf("🛑 Шаг 2: закрываю tasksChan (поварам больше не дают задачи)\n")
		close(r.tasksChan)

		fmt.Printf("🛑 Шаг 3: жду завершения работы всех поваров...\n")
		r.workersWG.Wait()

		fmt.Printf("🛑 Шаг 4: все повара закончили, закрываю readyDishesChan\n")
		close(r.readyDishesChan)

		fmt.Printf("✅ GracefulShutdown: завершение выполнено успешно\n")
		r.StatsReporter()
	}()
}

func (r *Restaurant) generateRandomOrder(number int) Order {
	dishes := rand.Intn(5) + 1
	sliceDish := make([]Dish, 0, dishes)
	var totalCost float64 = 0

	for i := 0; i < dishes; i++ {
		sliceDish = append(sliceDish, r.menu[rand.Intn(16)])
		totalCost += sliceDish[i].Price
	}

	return Order{
		ID:        int(r.stats.TotalOrders.Add(1)),
		Customer:  "Customer " + strconv.Itoa(number),
		Items:     sliceDish,
		Status:    StatusNew,
		TotalCost: totalCost,
		CreatedAt: time.Now(),
	}
}

func (r *Restaurant) TopNDishes() {
	scanner := bufio.NewScanner(os.Stdin)
	fmt.Printf("Введите топ n блюд: ")
	scanner.Scan()
	n, _ := strconv.Atoi(scanner.Text())

	sliceDish := make([]StatsDish, 0, 15)
	for key, val := range r.stats.PopularDishes {
		sliceDish = append(sliceDish, StatsDish{
			name:  key,
			count: val,
		})
	}

	sort.Slice(sliceDish, func(i, j int) bool {
		return sliceDish[i].count > sliceDish[j].count
	})

	if n > len(sliceDish) {
		n = len(sliceDish)
	}

	for i := 0; i < n; i++ {
		for _, val := range MenuByID {
			if sliceDish[i].name == val.Name {
				fmt.Printf("%d. 🍽️ %-20s | %-10s | %f₽ | %8v | Сложность: %d\n",
					i,
					val.Name,
					val.Category,
					val.Price,
					val.PrepTime,
					val.Complexity)
			}
		}
	}

}

func (r *Restaurant) AvgTimePrep() {
	var allTime time.Duration

	r.ordersMu.RLock()
	for _, val := range r.ordersMap {
		duration := val.ReadyAt.Sub(val.CreatedAt)
		allTime += duration
	}
	r.ordersMu.RUnlock()

	if int(r.stats.TotalOrders.Load()) != 0 {
		r.stats.AvgPrepTime = allTime / time.Duration(r.stats.TotalOrders.Load())
	}

	fmt.Printf("Среднее время выолнения заказа %v\n", r.stats.AvgPrepTime)
}
