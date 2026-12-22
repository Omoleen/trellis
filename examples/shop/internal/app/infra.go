// Package app is the composition root: it builds the infrastructure from
// configuration, builds the domain modules, and wires them together.
package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib" // database/sql driver for cmd/migrate

	"github.com/omoleen/trellis/cache"
	cachememory "github.com/omoleen/trellis/cache/memory"
	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/events"
	"github.com/omoleen/trellis/idempotency"
	"github.com/omoleen/trellis/instances"
	"github.com/omoleen/trellis/jobs"
	jobsmemory "github.com/omoleen/trellis/jobs/memory"
	jobspostgres "github.com/omoleen/trellis/jobs/postgres"
	"github.com/omoleen/trellis/observability"
	"github.com/omoleen/trellis/pubsub"
	pubsubmemory "github.com/omoleen/trellis/pubsub/memory"
	pubsubpostgres "github.com/omoleen/trellis/pubsub/postgres"
	"github.com/omoleen/trellis/timeutil"

	"github.com/omoleen/trellis/examples/shop/internal/config"
)

// Infra is everything the modules share. The queue driver is attached after
// the modules have registered their job kinds (Attach).
type Infra struct {
	Config      config.Config
	Logger      *slog.Logger
	Telemetry   *observability.Providers
	DB          *pgxpool.Pool // app_rw
	OwnerDB     *sql.DB       // app_owner; cmd/migrate only
	Platform    *database.TxManager
	Queue       *jobs.Queue
	QueueDriver jobs.Driver
	Events      *events.Bus
	PubSub      pubsub.Broker
	Cache       cache.Store
	Idempotency *idempotency.Store
	Instances   *instances.Registry
	closers     []func(context.Context) error
}

// NewInfra opens what cfg.Role needs.
func NewInfra(ctx context.Context, cfg config.Config) (*Infra, error) {
	instance := cfg.InstanceID
	if instance == "" {
		instance, _ = os.Hostname() // empty is fine: the role still names the process
	}
	tel, err := observability.Init(ctx, observability.Config{
		ServiceName: cfg.ServiceName, Version: cfg.Version, Environment: cfg.Env, InstanceID: instance,
		LogLevel: level(cfg.LogLevel), LogFormat: cfg.LogFormat, Export: cfg.OTLPExport, SampleRatio: cfg.TraceSampleRatio,
	})
	if err != nil {
		return nil, err
	}
	i := &Infra{Config: cfg, Logger: tel.Logger, Telemetry: tel}
	if cfg.Role == "migrate" {
		i.OwnerDB, err = sql.Open("pgx", cfg.MigratorDatabaseURL)
		if err != nil {
			return nil, err
		}
		i.OwnerDB.SetMaxOpenConns(4)
		i.OwnerDB.SetMaxIdleConns(1)
		return i, nil
	}
	if i.DB, err = database.NewPool(ctx, cfg.DatabaseURL, cfg.ServiceName+"-"+cfg.Role, cfg.DBMaxConns, cfg.DBMinConns); err != nil {
		return nil, err
	}
	i.Platform = database.NewTxManager(i.DB, nil, "platform_rw", false)
	i.Queue = jobs.New(i.Logger, timeutil.System{}.Now)
	i.Events = events.NewBus(i.Queue, timeutil.System{}.Now, cfg.ServiceName)
	i.Idempotency = idempotency.New(i.Platform, 0)
	i.Instances = instances.New(i.Platform, instances.Options{ID: instance + "/" + cfg.Role, Role: cfg.Role, Version: cfg.Version}, i.Logger)
	switch cfg.PubSubBackend {
	case "postgres":
		i.PubSub = pubsubpostgres.New(ctx, i.DB, i.Logger)
	case "memory":
		i.PubSub = pubsubmemory.New()
	}
	i.closers = append(i.closers, func(context.Context) error { return i.PubSub.Close() })
	switch cfg.CacheBackend {
	case "memory":
		store := cachememory.New(10_000, i.PubSub, timeutil.System{})
		i.Cache = store
		i.closers = append(i.closers, func(context.Context) error { return store.Close() })
	case "none":
		i.Cache = cache.None{}
	}
	return i, nil
}

// Attach builds the queue driver once every module has registered its job
// kinds, and attaches it to the queue.
func (i *Infra) Attach(queues []jobs.QueueConfig) error {
	switch i.Config.QueueBackend {
	case "postgres":
		d, err := jobspostgres.New(i.DB, i.Queue.Kinds(), queues, i.Config.Role == "worker")
		if err != nil {
			return err
		}
		i.QueueDriver = d
	case "memory":
		i.QueueDriver = jobsmemory.New()
	default:
		return fmt.Errorf("unknown QUEUE_BACKEND %q", i.Config.QueueBackend)
	}
	i.Queue.Attach(i.QueueDriver)
	return nil
}

// Close runs after every runner has stopped.
func (i *Infra) Close(ctx context.Context) error {
	var errs []error
	for j := len(i.closers) - 1; j >= 0; j-- {
		errs = append(errs, i.closers[j](ctx))
	}
	if i.OwnerDB != nil {
		errs = append(errs, i.OwnerDB.Close())
	}
	if i.DB != nil {
		i.DB.Close()
	}
	errs = append(errs, i.Telemetry.Shutdown(ctx)) // flush telemetry last
	return errors.Join(errs...)
}

func level(s string) slog.Level {
	var l slog.Level
	if err := l.UnmarshalText([]byte(strings.ToUpper(s))); err != nil {
		return slog.LevelInfo
	}
	return l
}
