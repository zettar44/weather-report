package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync"
	"time"
	"weather-report/cmd/internal/client/http/geocoding"
	"weather-report/cmd/internal/client/http/geocoding/open_meteo"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/go-co-op/gocron/v2"
)

const (
	httpPort = ":3000"
	city     = "moscow"
)

type reading struct {
	Timestamp   time.Time
	Temperature float64
}

type stroge struct {
	data map[string][]reading
	mu   sync.RWMutex
}

func main() {
	r := chi.NewRouter()
	r.Use(middleware.Logger)

	storage := &stroge{
		data: make(map[string][]reading),
	}

	r.Get("/{city}", func(w http.ResponseWriter, r *http.Request) {
		cityName := chi.URLParam(r, "city")
		fmt.Printf("requested city:%s/n", cityName)

		storage.mu.RLock()
		defer storage.mu.RUnlock()

		reading, ok := storage.data[cityName]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			w.Write([]byte("not found"))
			return
		}

		raw, err := json.Marshal(reading)
		if err != nil {

			log.Println(err)
			return
		}

		_, err = w.Write(raw)
		if err != nil {
			log.Println(err)
		}
	})

	wg := sync.WaitGroup{}
	wg.Add(2)
	go func() {

		defer wg.Done()
		fmt.Println("start serv" + httpPort)

		err := http.ListenAndServe(httpPort, r)
		if err != nil {
			panic(err)
		}

	}()

	s, err := gocron.NewScheduler()
	if err != nil {
		panic(err)
	}
	jobs, err := ititJobs(s, storage)
	if err != nil {
		panic(err)
	}
	go func() {
		defer wg.Done()
		fmt.Printf("starting jobs: %v/n", jobs[0].ID())
		s.Start()
	}()
	wg.Wait()

}

func ititJobs(scheduler gocron.Scheduler, storage *stroge) ([]gocron.Job, error) {

	httpClient := &http.Client{
		Timeout: 10 * time.Second,
	}

	geocodingClient := geocoding.NewClient(httpClient)
	openMeteoClient := open_meteo.NewClient(httpClient)

	j, err := scheduler.NewJob(
		gocron.DurationJob(
			10*time.Second,
		),
		gocron.NewTask(
			func() {
				geoRes, err := geocodingClient.GetCoords(city)
				if err != nil {
					log.Println(err)
					return
				}

				openMeteoRes, err := openMeteoClient.GetTemperature(geoRes.Latitude, geoRes.Longitude)
				if err != nil {
					log.Println(err)
					return
				}
				storage.mu.Lock()
				defer storage.mu.Unlock()

				timestamp, err := time.Parse("2006-01-02T15:04", openMeteoRes.Current.Time)
				if err != nil {
					log.Println(err)
					return
				}
				storage.data[city] = append(storage.data[city], reading{
					Timestamp:   timestamp,
					Temperature: openMeteoRes.Current.Temperature2m,
				})

				fmt.Printf("%v updated data for city:%s, temperature:%f, timestamp:%s\n", city, city, openMeteoRes.Current.Temperature2m, timestamp.String())
			},
		),
	)
	if err != nil {
		return nil, err
	}
	return []gocron.Job{j}, nil

}

func cronRun(s gocron.Scheduler, j gocron.Job) {

	fmt.Println(j.ID())

	s.Start()
}
