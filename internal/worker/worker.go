// Package worker предоставляет фоновый воркер для обработки заказов.
package worker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go-musthave-diploma-tpl/internal/accrual"
	"go-musthave-diploma-tpl/internal/logger"
	"go-musthave-diploma-tpl/internal/storage"
)

// OrderServiceAPI интерфейс для взаимодействия с сервисом заказов
// Определён рядом с потребителем (worker) для соблюдения DIP
type OrderServiceAPI interface {
	GetOrdersByStatus(ctx context.Context, status string, limit int) <-chan storage.Order
	ProcessOrderAccrual(ctx context.Context, orderID int64, userID int64, status string, accrual *float64, orderNumber string) error
	UpdateOrderStatus(ctx context.Context, orderID int64, status string, accrual *float64) error
}

// AccrualClient интерфейс для взаимодействия с системой расчёта начислений
// Определён рядом с потребителем (worker) для соблюдения DIP
type AccrualClient interface {
	GetOrderInfo(ctx context.Context, number string) (*accrual.OrderInfo, error)
}

// Option универсальная функциональная опция с валидацией
// Позволяет применять один и тот же паттерн для Config, Worker и других типов
type Option[T any] func(T) error

// Apply применяет набор опций к целевому объекту с валидацией
func Apply[T any](target T, opts ...Option[T]) error {
	for _, opt := range opts {
		if err := opt(target); err != nil {
			return err
		}
	}
	return nil
}

// Config конфигурация воркера
type Config struct {
	pollInterval time.Duration
	batchLimit   int
	retryDelay   time.Duration
}

// DefaultConfig возвращает конфигурацию по умолчанию
func DefaultConfig() Config {
	return Config{
		pollInterval: time.Second * 1,
		batchLimit:   10,
		retryDelay:   time.Second * 60,
	}
}

// WithPollInterval устанавливает интервал опроса заказов
func WithPollInterval(d time.Duration) Option[*Config] {
	return func(c *Config) error {
		if d > 0 {
			c.pollInterval = d
		}
		return nil
	}
}

// WithBatchLimit устанавливает максимальное количество заказов за один цикл
func WithBatchLimit(n int) Option[*Config] {
	return func(c *Config) error {
		if n > 0 {
			c.batchLimit = n
		}
		return nil
	}
}

// WithRetryDelay устанавливает задержку перед повторной попыткой при rate limit
func WithRetryDelay(d time.Duration) Option[*Config] {
	return func(c *Config) error {
		if d > 0 {
			c.retryDelay = d
		}
		return nil
	}
}

// BuildConfig создаёт конфигурацию с применением опций
func BuildConfig(opts ...Option[*Config]) (Config, error) {
	cfg := DefaultConfig()
	if err := Apply(&cfg, opts...); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// PollInterval возвращает интервал опроса заказов
func (c Config) PollInterval() time.Duration {
	return c.pollInterval
}

// BatchLimit возвращает максимальное количество заказов за один цикл
func (c Config) BatchLimit() int {
	return c.batchLimit
}

// RetryDelay возвращает задержку перед повторной попыткой при rate limit
func (c Config) RetryDelay() time.Duration {
	return c.retryDelay
}

// Worker фоновый воркер обработки заказов
type Worker struct {
	config        Config
	orderService  OrderServiceAPI
	accrualClient AccrualClient
	stopChan      chan struct{}
	wg            sync.WaitGroup
}

// WithOrderService устанавливает сервис заказов с валидацией
func WithOrderService(s OrderServiceAPI) Option[*Worker] {
	return func(w *Worker) error {
		if s == nil {
			return errors.New("order service cannot be nil")
		}
		w.orderService = s
		return nil
	}
}

// WithAccrualClient устанавливает клиент accrual системы с валидацией
func WithAccrualClient(c AccrualClient) Option[*Worker] {
	return func(w *Worker) error {
		if c == nil {
			return errors.New("accrual client cannot be nil")
		}
		w.accrualClient = c
		return nil
	}
}

// WithConfig устанавливает конфигурацию воркера
func WithConfig(cfg Config) Option[*Worker] {
	return func(w *Worker) error {
		w.config = cfg
		return nil
	}
}

// New создаёт новый воркер с использованием функциональных опций
func New(opts ...Option[*Worker]) (*Worker, error) {
	w := &Worker{
		config:   DefaultConfig(),
		stopChan: make(chan struct{}),
	}

	if err := Apply(w, opts...); err != nil {
		return nil, err
	}

	return w, nil
}

// Run запускает воркера в фоновом режиме
func (w *Worker) Run(ctx context.Context) {
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		w.run(ctx)
	}()
}

// run основной цикл воркера
func (w *Worker) run(ctx context.Context) {
	ticker := time.NewTicker(w.config.PollInterval())
	defer ticker.Stop()

	logger.Info("Worker started", "poll_interval", w.config.PollInterval())

	// Запускаем обработку сразу при старте
	w.processOrders(ctx)

	for {
		select {
		case <-ctx.Done():
			logger.Info("Worker: context canceled, stopping")
			return

		case <-w.stopChan:
			logger.Info("Worker: stop signal received")
			return

		case <-ticker.C:
			w.processOrders(ctx)
		}
	}
}

// processOrders обрабатывает заказы
func (w *Worker) processOrders(ctx context.Context) {
	// Получаем заказы со статусом NEW и PROCESSING
	for order := range w.orderService.GetOrdersByStatus(ctx, "NEW", w.config.BatchLimit()) {
		select {
		case <-ctx.Done():
			logger.Info("Worker: context canceled during NEW orders processing")
			return
		default:
			w.processOrder(ctx, order.ID, order.UserID, order.Number)
		}
	}

	for order := range w.orderService.GetOrdersByStatus(ctx, "PROCESSING", w.config.BatchLimit()) {
		select {
		case <-ctx.Done():
			logger.Info("Worker: context canceled during PROCESSING orders processing")
			return
		default:
			w.processOrder(ctx, order.ID, order.UserID, order.Number)
		}
	}
}

// processOrder обрабатывает один заказ
func (w *Worker) processOrder(ctx context.Context, orderID int64, userID int64, orderNumber string) {
	logger.Debug("Worker: processing order", "order", orderNumber, "id", orderID)

	// Создаём контекст с таймаутом для обработки одного заказа
	// Это гарантирует, что shutdown не будет ждать бесконечно
	orderCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	info, err := w.accrualClient.GetOrderInfo(orderCtx, orderNumber)
	if err != nil {
		// Проверяем на rate limit
		var rateLimitErr *RateLimitError
		if errors.As(err, &rateLimitErr) {
			// Rate limit - ждём и повторяем позже
			logger.Warn("Worker: rate limit", "order", orderNumber, "retry_after", rateLimitErr.RetryAfter)
			return
		}

		if errors.Is(err, ErrOrderNotFound) {
			// Заказ не найден в системе accrual - оставляем как NEW для повторной попытки
			logger.Debug("Worker: order not found in accrual system", "order", orderNumber)
			return
		}

		logger.Error("Worker: error getting order info", "order", orderNumber, "error", err)
		return
	}

	// Определяем статус для обновления
	var newStatus string
	switch info.Status {
	case accrual.StatusRegistered:
		newStatus = "PROCESSING"
	case accrual.StatusInvalid:
		newStatus = "INVALID"
	case accrual.StatusProcessing:
		newStatus = "PROCESSING"
	case accrual.StatusProcessed:
		newStatus = "PROCESSED"
	}

	// Если статус PROCESSED и есть начисление — начисляем баллы
	if info.Status == accrual.StatusProcessed && info.Accrual != nil && *info.Accrual > 0 {
		if err := w.orderService.ProcessOrderAccrual(orderCtx, orderID, userID, "PROCESSED", info.Accrual, orderNumber); err != nil {
			logger.Error("Worker: failed to process accrual", "order", orderNumber, "error", err)
			return
		}
		logger.Info("Worker: accrued points", "order", orderNumber, "accrual", *info.Accrual)
	} else {
		// Просто обновляем статус без начисления
		if err := w.orderService.UpdateOrderStatus(orderCtx, orderID, newStatus, info.Accrual); err != nil {
			logger.Error("Worker: failed to update order status", "order", orderNumber, "error", err)
			return
		}
	}

	logger.Info("Worker: order status updated", "order", orderNumber, "status", newStatus)
}

// Stop останавливает воркера
func (w *Worker) Stop() {
	close(w.stopChan)
	w.wg.Wait()
}

// Shutdown gracefully останавливает воркера
func (w *Worker) Shutdown(ctx context.Context) error {
	close(w.stopChan)

	done := make(chan struct{})
	go func() {
		w.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		logger.Info("Worker shutdown completed")
		return nil
	case <-ctx.Done():
		logger.Warn("Worker shutdown timed out")
		return ctx.Err()
	}
}

// RateLimitError ошибка превышения лимита запросов
type RateLimitError struct {
	RetryAfter time.Duration
}

func (e *RateLimitError) Error() string {
	return fmt.Sprintf("rate limit exceeded, retry after %v", e.RetryAfter)
}

// ErrOrderNotFound заказ не найден в системе accrual
var ErrOrderNotFound = errors.New("order not found in accrual system")
