package main

import (
	"encoding/json"
	"log"
	"math/rand/v2"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strconv"
	"strings"
)

type Config struct {
	Port                   string
	MonolithURL            string
	MoviesServiceURL       string
	EventsServiceURL       string
	GradualMigration       bool
	MoviesMigrationPercent int
}

var config Config

func main() {
	loadConfig()

	http.HandleFunc("/", proxyHandler)

	log.Printf("Starting proxy on port %s", config.Port)
	log.Fatal(http.ListenAndServe(":"+config.Port, nil))
}

func loadConfig() {
	config.Port = getEnvDefault("PORT", "8000")
	config.MonolithURL = os.Getenv("MONOLITH_URL")
	config.MoviesServiceURL = os.Getenv("MOVIES_SERVICE_URL")
	config.EventsServiceURL = os.Getenv("EVENTS_SERVICE_URL")
	config.GradualMigration = os.Getenv("GRADUAL_MIGRATION") == "true"

	if i, err := strconv.Atoi(os.Getenv("MOVIES_MIGRATION_PERCENT")); err == nil {
		config.MoviesMigrationPercent = i
	} else {
		log.Printf("MOVIES_MIGRATION_PERCENT invalid or missing, defaulting to 0")
	}
}

func getEnvDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func proxyHandler(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	if path == "/health" {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]bool{"status": true})
		return
	}
	var targetUrl string
	switch {
	case strings.HasPrefix(path, "/api/movies"):
		targetUrl = getMovieUrl()
	case strings.HasPrefix(path, "/api/events"):
		targetUrl = config.EventsServiceURL
	default:
		targetUrl = config.MonolithURL
	}
	forwardRequest(targetUrl, w, r)
}

func getMovieUrl() string {
	if !config.GradualMigration {
		return config.MonolithURL
	}
	if rand.IntN(100) < config.MoviesMigrationPercent {
		return config.MoviesServiceURL
	}
	return config.MonolithURL
}

func forwardRequest(targetUrl string, w http.ResponseWriter, r *http.Request) {
	target, err := url.Parse(targetUrl)
	if err != nil {
		http.Error(w, "Bad gateway: invalid target URL", http.StatusBadGateway)
		return
	}
	httputil.NewSingleHostReverseProxy(target).ServeHTTP(w, r)
}
