// Command operator runs the jobscheduler.dev controllers: today, the Tenant controller, which provisions a tenant's
// API key (as a Secret) and queue limits in the scheduler's database from a Kubernetes resource.
//
// Configuration: DATABASE_URL (required) and the flags below.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/vasistamagam/distributed-jobscheduler/internal/queue"
	v1 "github.com/vasistamagam/distributed-jobscheduler/operator/api/v1alpha1"
	"github.com/vasistamagam/distributed-jobscheduler/operator/internal/controller"
	"github.com/vasistamagam/distributed-jobscheduler/operator/internal/provision"
)

func main() {
	if err := run(); err != nil {
		slog.Error("operator failed", "err", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		metricsAddr = flag.String("metrics-bind-address", ":8080", "address of the Prometheus /metrics endpoint")
		probeAddr   = flag.String("health-probe-bind-address", ":8081", "address of /healthz and /readyz")
		leaderElect = flag.Bool("leader-elect", false, "elect one active replica through a Lease (required when running more than one)")
		leaderNS    = flag.String("leader-election-namespace", "", "namespace of the Lease (default: the pod's namespace)")
		resync      = flag.Duration("resync", controller.DefaultResync, "how often a converged Tenant is re-checked for drift")
		dbConns     = flag.Int("db-max-conns", 3, "size of the database connection pool")
		watchNS     = flag.String("watch-namespace", "", "only reconcile Tenants in this namespace (default: all). Namespaced mode needs only a Role, "+
			"but then a tenantId is only checked for conflicts inside that namespace")
	)
	flag.Parse()

	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctrl.SetLogger(logr.FromSlogHandler(log.Handler()))

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return fmt.Errorf("DATABASE_URL is required")
	}
	ctx := ctrl.SetupSignalHandler()
	pool, err := queue.Connect(ctx, dsn, int32(*dbConns), 30*time.Second)
	if err != nil {
		return fmt.Errorf("connect to the database: %w", err)
	}
	defer pool.Close()
	prov := provision.NewPostgres(pool)

	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return err
	}
	if err := v1.AddToScheme(scheme); err != nil {
		return err
	}
	opts := ctrl.Options{
		Scheme:                        scheme,
		Metrics:                       metricsserver.Options{BindAddress: *metricsAddr},
		HealthProbeBindAddress:        *probeAddr,
		LeaderElection:                *leaderElect,
		LeaderElectionID:              "jobscheduler-operator.jobscheduler.dev",
		LeaderElectionNamespace:       *leaderNS,
		LeaderElectionReleaseOnCancel: true,
		// Never cache Secrets: the controller reads them with the API reader, and an informer would need list/watch on
		// every Secret in the cluster.
		Client: client.Options{Cache: &client.CacheOptions{DisableFor: []client.Object{&corev1.Secret{}}}},
	}
	if *watchNS != "" {
		opts.Cache = cache.Options{DefaultNamespaces: map[string]cache.Config{*watchNS: {}}}
	}
	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), opts)
	if err != nil {
		return fmt.Errorf("create manager: %w", err)
	}
	if err := (&controller.TenantReconciler{
		Client: mgr.GetClient(), Provisioner: prov, NewKey: queue.GenerateAPIKey, Resync: *resync,
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("set up the tenant controller: %w", err)
	}
	if err := mgr.AddHealthzCheck("ping", healthz.Ping); err != nil {
		return err
	}
	// Ready means "can do its job": a pod that cannot reach the database must not look healthy to a rollout.
	if err := mgr.AddReadyzCheck("database", func(*http.Request) error {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		return prov.Ping(c)
	}); err != nil {
		return err
	}
	log.Info("starting operator", "leaderElect", *leaderElect, "resync", resync.String(), "watchNamespace", *watchNS)
	return mgr.Start(ctx)
}
