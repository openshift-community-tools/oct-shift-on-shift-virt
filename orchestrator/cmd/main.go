package main

import (
	"github.com/openshift-community-tools/oct-storefront/backend-security-kit/auth"
	"github.com/openshift-community-tools/oct-storefront/backend-security-kit/kubeclient"
	"log/slog"

	"context"
	"crypto/tls"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/api"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/k8s"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/logging"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/orchestrator"
)

func main() {
	logger := logging.New()
	logger.Info("starting oct-shift-on-shift-virt orchestrator")

	kubeconfig := os.Getenv("KUBECONFIG")
	client, err := k8s.NewClient(kubeconfig)
	if err != nil {
		logger.Error("failed to create kubernetes client", "error", err.Error())
		os.Exit(1)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()

	// Older orchestrators granted themselves a redundant supplemental
	// ClusterRole/Binding at start; remove it (best effort).
	if err := k8s.RemoveLegacySupplementalRBAC(ctx, client); err != nil {
		logger.Info("could not remove the legacy supplemental RBAC; delete it by hand (docs/uninstall.md)", "error", err.Error())
	}

	engine := orchestrator.NewEngine(client, logger)
	go func() {
		if err := engine.Watch(ctx); err != nil && ctx.Err() == nil {
			logger.Error("engine watch failed", "error", err.Error())
		}
	}()

	apiServer := api.NewServer(client, logger)

	// Every API route is checked with the caller's own token (backend-security-kit).
	// The console proxy forwards it (ConsolePlugin authorization: UserToken). This
	// existing extension ships AUTH_MODE=audit; a cluster admin enables enforce in the
	// cluster policy (backends.oct-shift-on-shift-virt.authMode).
	kc, err := kubeclient.InCluster()
	if err != nil {
		logger.Error("kubeclient for access reviews", "error", err.Error())
		os.Exit(1)
	}
	// JSON like the orchestrator's own logs.
	authLog := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("component", "auth")
	policy := auth.NewPolicySource(kc, 0, authLog)
	go policy.Run(ctx)
	table, err := apiServer.AuthRoutes()
	if err != nil {
		logger.Error("permission table", "error", err.Error())
		os.Exit(1)
	}
	authz, err := auth.New(auth.Options{
		Extension: "oct-shift-on-shift-virt",
		Mode:      auth.ModeFromEnv(),
		Client:    kc,
		Policy:    policy,
		Logger:    authLog,
		// Name the caller in the auth log lines (a TokenReview per new token,
		// cached; needs tokenreviews create in deploy/install.yaml).
		IdentifyUsers: true,
	}, table)
	if err != nil {
		logger.Error("permission table", "error", err.Error())
		os.Exit(1)
	}

	port := os.Getenv("PORT")
	if port == "" {
		port = "8443"
	}

	certFile := os.Getenv("TLS_CERT")
	if certFile == "" {
		certFile = "/var/serving-cert/tls.crt"
	}
	keyFile := os.Getenv("TLS_KEY")
	if keyFile == "" {
		keyFile = "/var/serving-cert/tls.key"
	}

	server := &http.Server{
		Addr:         fmt.Sprintf(":%s", port),
		Handler:      authz.Handler(),
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	if _, err := os.Stat(certFile); err == nil {
		logger.Info("starting HTTPS server", "port", port)
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			logger.Error("failed to load TLS cert", "error", err.Error())
			os.Exit(1)
		}
		server.TLSConfig = &tls.Config{
			Certificates: []tls.Certificate{cert},
			MinVersion:   tls.VersionTLS12,
		}
		go func() {
			if err := server.ListenAndServeTLS("", ""); err != nil && err != http.ErrServerClosed {
				logger.Error("HTTPS server failed", "error", err.Error())
				cancel()
			}
		}()
	} else {
		logger.Info("TLS cert not found, starting HTTP server", "port", port)
		go func() {
			if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				logger.Error("HTTP server failed", "error", err.Error())
				cancel()
			}
		}()
	}

	<-ctx.Done()
	logger.Info("shutting down")

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()
	server.Shutdown(shutdownCtx)
}
