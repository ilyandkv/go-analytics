package clickhouse

import (
	"context"
	"fmt"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
)

type Config struct {
	// TODO: Рассмотреть возможность поддержки кластера ClickHouse (несколько адресов)
	Addr     string
	Database string
	User     string
	Password string
}

type Client struct {
	conn     ch.Conn
	database string
}

func NewClient(cfg Config) (*Client, error) {
	conn, err := ch.Open(&ch.Options{
		Addr: []string{cfg.Addr},
		Auth: ch.Auth{
			// TODO: Подключение к БД default ненадежно для продакшена (выносить миграции в отдельный инструмент и подключаться к готовой БД?)
			Database: "default",
			Username: cfg.User,
			Password: cfg.Password,
		},
		Settings: ch.Settings{
			"max_execution_time": 60,
		},
		Compression: &ch.Compression{
			Method: ch.CompressionLZ4,
		},
		DialTimeout:     10 * time.Second,
		MaxOpenConns:    5,
		MaxIdleConns:    5,
		ConnMaxLifetime: 1 * time.Hour,
	})

	if err != nil {
		return nil, fmt.Errorf("Не удалось открыть соединение с ClickHouse: %w.", err)
	}

	return &Client{
		conn:     conn,
		database: cfg.Database,
	}, nil
}

func (c *Client) Ping(ctx context.Context) error {
	return c.conn.Ping(ctx)
}

func (c *Client) Close() error {
	return c.conn.Close()
}

// TODO: Рассмотреть использование отдельных инструментов для миграций
func (c *Client) Migrate(ctx context.Context) error {
	err := c.conn.Exec(ctx, fmt.Sprintf("CREATE DATABASE IF NOT EXISTS %s", c.database))
	if err != nil {
		return fmt.Errorf("Не удалось выполнить миграцию ClickHouse, ошибка создания базы данных: %w.", err)
	}

	err = c.conn.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s.events
		(
			timestamp     DateTime64(3, 'UTC')     COMMENT 'Время события на клиенте, мс',
			project_id    LowCardinality(String)   COMMENT 'Идентификатор проекта',
			event_type    LowCardinality(String)   COMMENT 'Тип события',
			user_id       String                   COMMENT 'Идентификатор пользователя',
			session_id    String                   COMMENT 'Идентификатор сессии',
			platform      LowCardinality(String)   COMMENT 'Платформа',
			event_id      UUID                     COMMENT 'UUID v7',
			received_at   DateTime64(3, 'UTC')     COMMENT 'Время получения на сервере',
			properties    Map(String, String)      COMMENT 'Произвольные атрибуты события'
		)
		ENGINE = ReplacingMergeTree(received_at)
		PARTITION BY toYYYYMM(timestamp)
		ORDER BY (project_id, event_type, toDate(timestamp), event_id)
	`, c.database))
	if err != nil {
		return fmt.Errorf("Не удалось выполнить миграцию ClickHouse, ошибка создания таблицы: %w.", err)
	}

	return nil
}
